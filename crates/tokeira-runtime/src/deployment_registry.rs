//! Durable Worker Deployment registry: the namespace-scoped control-plane state
//! machine behind the v2 worker-deployment RPCs (deployment + version CRUD,
//! current/ramping routing selection, compute config, version metadata, manager
//! identity, and drainage).
//!
//! # Placement
//!
//! Temporal implements Worker Deployments as system workflows
//! (`service/worker/workerdeployment/workflow.go:281-295 @ v1.32.0`).
//! Tokeira keeps this control-plane state separate from user run history.
//! The runtime owns the decisions and `WorkerDeploymentRepository` in
//! `tokeira-storage` commits one document per deployment by compare-and-swap.
//!
//! # Mutation discipline
//!
//! Each conditional write validates the snapshot it replaces and retries
//! from a fresh read on conflict. A routing rejection preserves earlier
//! starts. A deployment can outlive a rejected update, and a version can
//! outlive a failed queue check without taking traffic
//! (`service/history/api/multioperation/api.go:344-374` and
//! `service/worker/workerdeployment/workflow.go:869-888,946-957,1031-1049,1371-1406 @ v1.32.0`).
//!
//! # While a store is upgraded from 0.9.1
//!
//! A deployment belongs to no shard, so nodes of both releases read it and write
//! it back. Until the upgrade is finished ([`SharedForms`]), the registry stores
//! only the fields that 0.9.1 has and answers from them. It refuses the two
//! changes that they can't hold: payload metadata that isn't text, and a ramp
//! that leaves the share of unversioned workers behind on some queues. The first
//! write after the finish adds each queue's route and the public token.

mod pollers;
mod registration;

pub use pollers::{PeerPollRecords, PeerPolls};

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    future::Future,
    sync::{Arc, Mutex, OnceLock},
};

use thiserror::Error;
use time::{Duration, OffsetDateTime};
use tokeira_clock::{Clock, system_clock};
use tokeira_storage::{
    BuildId, ComputeConfig, ComputeConfigScalingGroup, ComputeProvider, ComputeScaler,
    ConflictToken, ConflictsExhausted, DeploymentCasResult, DeploymentKey, DeploymentName,
    DeploymentTaskQueueType, DeploymentTooLarge, DrainageInfo, PersistenceCapacityExhausted,
    RoutingConfigUpdateState, RunRepository, SharedForms, SharedFormsHandle, StorageClosed,
    StoredQueueRouting, StoredRoutingConfig, StoredVersion, StoredWorkerDeployment,
    UpgradeNotFinished, VersionDrainageStatus, VersionMetadata, VersionTaskQueue,
    WorkerComputeProviderCheck, WorkerDeploymentRepository, WorkerDeploymentVersionKey,
    WorkerDeploymentVersionStatus, codec::UnknownStoredForm, is_store_outage,
};
use tokeira_types::{
    BuildId as RuntimeBuildId, ControllerInstanceKey, DeploymentId, NamespaceId, Payload,
    TaskQueueName, WorkerTaskClass,
};

use tokio::{
    sync::{OnceCell, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use self::pollers::VersionPollers;
use crate::{
    DisabledWorkerComputeSink, WorkerComputeNamespace, WorkerComputeReconcileSink,
    WorkerComputeReconciler, WorkerRegistry,
};

/// Bound revision retries for registry mutations and the accompanying
/// controller update so contention cannot hold a deployment RPC indefinitely.
pub(crate) const MAX_CAS_ATTEMPTS: usize = 32;
// The production deployment limit also bounds the namespace count because
// admission only needs to know whether there is room for one more name.
// common/dynamicconfig/constants.go:1518-1522 and
// service/worker/workerdeployment/client.go:1525-1535 @ v1.32.0
const MAX_DEPLOYMENTS_PER_NAMESPACE: usize = 100;
const MAX_DEPLOYMENT_PAGE_SIZE: usize = 100;
const MAX_VERSIONS_PER_DEPLOYMENT: usize = 100;
const MAX_TASK_QUEUE_FAMILIES_PER_VERSION: usize = 100;
const ACTIVE_POLLER_WINDOW: Duration = Duration::minutes(5);
const DRAINAGE_VISIBILITY_GRACE_PERIOD: Duration = Duration::minutes(3);
const DRAINAGE_REFRESH_INTERVAL: Duration = Duration::minutes(3);
// Keep sparse queues available through a refresh outage for as long as
// matching keeps an idle partition loaded, independently of the refresh rate.
// common/dynamicconfig/constants.go:1320-1324, service/matching/physical_task_queue_manager.go:172-176,
// service/matching/liveness.go:35-48 @ v1.32.0
const ROUTING_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5 * 60);
/// Both DescribeTaskQueue and DispatchNexusTask use the regular matching
/// context, which also bounds a caller that supplies no deadline.
/// client/matching/client.go:29-33,366-368,457-459, client/matching/client_gen.go:208-210 @ v1.32.0
pub(crate) const MATCHING_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const VERSION_MEMBERSHIP_CACHE_TTL: Duration = Duration::seconds(1);
/// Bound the frequency of background namespace scans independently of history's
/// membership policy. One second keeps the usual propagation interval even when
/// conformance tests override history.versionMembershipCacheTTL.
pub(crate) const ROUTING_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(1);
// Negative answers can name arbitrary versions or queues. Count both kinds of
// answer against the history cache's default, not the number of stored builds
// (service/history/fx.go:504-518, common/dynamicconfig/constants.go:3240-3250 @ v1.32.0).
const VERSION_MEMBERSHIP_CACHE_MAX_SIZE: usize = 10_000;
// Independent of the demotion transport (common/dynamicconfig/constants.go:1508-1512,3260-3266 @ v1.32.0).
const VERSION_REACTIVATION_ENABLED: bool = true;
const TASK_ADD_RATE_WINDOW: Duration = Duration::seconds(30);
/// Reserved version string for unversioned workers; a `version` field carrying this
/// (or empty) resolves to a nil Version rather than a real `(deployment, build_id)`
/// pair (`common/worker_versioning/worker_versioning.go:1231 @ v1.32.0`).
const UNVERSIONED_VERSION_SENTINEL: &str = "__unversioned__";

/// Request-id prefix stamped on deployments and versions created lazily by a
/// versioned worker poll (rather than an explicit `CreateWorkerDeployment`).
///
/// v1.32.0 uses this prefix so a later explicit create that collides with an
/// auto-created deployment can report the "(auto-created from worker polls)"
/// provenance (`service/worker/workerdeployment/util.go:110` +
/// `client.go:1296 @ v1.32.0`).
const AUTO_CREATE_REQUEST_ID_PREFIX: &str = "_auto_create_";

#[cfg(not(feature = "conformance"))]
fn max_deployments_per_namespace() -> usize {
    MAX_DEPLOYMENTS_PER_NAMESPACE
}

#[cfg(feature = "conformance")]
fn max_deployments_per_namespace() -> usize {
    crate::conformance::reads()
        .get_i64("matching.maxDeployments")
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(MAX_DEPLOYMENTS_PER_NAMESPACE)
}

#[cfg(not(feature = "conformance"))]
fn max_versions_per_deployment() -> usize {
    MAX_VERSIONS_PER_DEPLOYMENT
}

#[cfg(feature = "conformance")]
fn max_versions_per_deployment() -> usize {
    crate::conformance::reads()
        .get_i64("matching.maxVersionsInDeployment")
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(MAX_VERSIONS_PER_DEPLOYMENT)
}

#[cfg(not(feature = "conformance"))]
fn max_task_queue_families_per_version() -> usize {
    MAX_TASK_QUEUE_FAMILIES_PER_VERSION
}

#[cfg(feature = "conformance")]
fn max_task_queue_families_per_version() -> usize {
    crate::conformance::reads()
        .get_i64("matching.maxTaskQueuesInDeploymentVersion")
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(MAX_TASK_QUEUE_FAMILIES_PER_VERSION)
}

/// How long after a poll its worker still counts as one of the version's
/// pollers.
#[cfg(not(feature = "conformance"))]
pub(crate) fn active_poller_window() -> Duration {
    ACTIVE_POLLER_WINDOW
}

#[cfg(feature = "conformance")]
pub(crate) fn active_poller_window() -> Duration {
    crate::conformance::reads()
        .get_duration("matching.PollerHistoryTTL")
        .and_then(|value| Duration::try_from(value).ok())
        .unwrap_or(ACTIVE_POLLER_WINDOW)
}

#[cfg(not(feature = "conformance"))]
fn drainage_visibility_grace_period() -> Duration {
    DRAINAGE_VISIBILITY_GRACE_PERIOD
}

#[cfg(feature = "conformance")]
fn drainage_visibility_grace_period() -> Duration {
    crate::conformance::reads()
        .get_duration("matching.wv.VersionDrainageStatusVisibilityGracePeriod")
        .and_then(|value| Duration::try_from(value).ok())
        .unwrap_or(DRAINAGE_VISIBILITY_GRACE_PERIOD)
}

#[cfg(not(feature = "conformance"))]
fn drainage_refresh_interval() -> Duration {
    DRAINAGE_REFRESH_INTERVAL
}

#[cfg(not(feature = "conformance"))]
fn version_membership_cache_ttl() -> Duration {
    VERSION_MEMBERSHIP_CACHE_TTL
}

#[cfg(feature = "conformance")]
fn version_membership_cache_ttl() -> Duration {
    crate::conformance::reads()
        .get_duration("history.versionMembershipCacheTTL")
        .and_then(|value| Duration::try_from(value).ok())
        .unwrap_or(VERSION_MEMBERSHIP_CACHE_TTL)
        .max(Duration::seconds(1))
}

#[cfg(not(feature = "conformance"))]
fn version_reactivation_enabled() -> bool {
    VERSION_REACTIVATION_ENABLED
}

#[cfg(feature = "conformance")]
fn version_reactivation_enabled() -> bool {
    crate::conformance::reads()
        .get_bool("history.enableVersionReactivationSignals")
        .unwrap_or(VERSION_REACTIVATION_ENABLED)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct VersionKey {
    namespace_id: NamespaceId,
    deployment_name: String,
    build_id: String,
}

#[derive(Default)]
struct MembershipCache {
    versions: HashMap<VersionKey, VersionMembership>,
    // A permit owns this entry even if eviction removes its last queue.
    // Only live tasks need reservations, never negative cache entries.
    in_flight: HashMap<VersionKey, WaitingStarts>,
    // Pending reads count towards capacity, but only completed answers
    // enter the eviction index. Evicting a slow read would duplicate it.
    entries: usize,
    expirations: BTreeSet<(OffsetDateTime, VersionKey, String)>,
}

#[derive(Default)]
struct VersionMembership {
    queues: HashMap<String, QueueMembership>,
    reactivated: u64,
}

#[derive(Default)]
struct WaitingStarts {
    newest_generation: u64,
    unchecked: bool,
}

type MembershipCell = OnceCell<Result<CachedMembership, RegistryError>>;

enum MembershipLookup {
    Cached(CachedMembership),
    Read(Arc<MembershipCell>),
}

struct QueueMembership {
    expires_at: OffsetDateTime,
    result: Arc<MembershipCell>,
    readers: usize,
}

impl MembershipCache {
    fn observe(
        &mut self,
        key: &VersionKey,
        queue: &str,
        now: OffsetDateTime,
        ttl: Duration,
    ) -> MembershipLookup {
        if let Some(version) = self.versions.get_mut(key)
            && let Some(entry) = version.queues.get_mut(queue)
        {
            // A slow read can outlast the TTL. Its waiters still need the same
            // result, especially if the store is timing out.
            if let Some(Ok(answer)) = entry.result.get() {
                if entry.expires_at > now {
                    return MembershipLookup::Cached(
                        answer.after_reactivation(version.reactivated),
                    );
                }
                self.remove_queue(key, queue);
            } else {
                entry.readers += 1;
                return MembershipLookup::Read(entry.result.clone());
            }
        }
        let result = Arc::new(OnceCell::new());
        if self.entries == VERSION_MEMBERSHIP_CACHE_MAX_SIZE {
            let Some((_, oldest, family)) = self.expirations.first().cloned() else {
                // All slots are reading distinct queues. Leave this miss
                // uncached to preserve the bound without blocking admission.
                return MembershipLookup::Read(result);
            };
            self.remove_queue(&oldest, &family);
        }
        self.entries += 1;
        self.versions.entry(key.clone()).or_default().queues.insert(
            queue.to_owned(),
            QueueMembership {
                expires_at: now + ttl,
                result: result.clone(),
                readers: 1,
            },
        );
        MembershipLookup::Read(result)
    }

    fn remove_queue(&mut self, key: &VersionKey, queue: &str) {
        let version = self.versions.get_mut(key).expect("indexed version");
        let entry = version.queues.remove(queue).expect("indexed queue");
        self.entries -= 1;
        self.expirations
            .remove(&(entry.expires_at, key.clone(), queue.to_owned()));
        if version.queues.is_empty() {
            self.versions.remove(key);
        }
    }
}

struct MembershipRead<'a> {
    cache: &'a Mutex<MembershipCache>,
    key: &'a VersionKey,
    queue: &'a str,
    cell: Arc<MembershipCell>,
}

impl MembershipRead<'_> {
    fn finish(&self, answer: CachedMembership) -> CachedMembership {
        let mut cache = self.cache.lock().expect("membership cache lock poisoned");
        let Some(version) = cache.versions.get_mut(self.key) else {
            return answer;
        };
        let answer = answer.after_reactivation(version.reactivated);
        // Only the first waiter to return indexes the answer. A detached
        // read still serves its waiters but must never index its replacement.
        if let Some(entry) = version.queues.get_mut(self.queue)
            && Arc::ptr_eq(&entry.result, &self.cell)
            && entry.readers != 0
        {
            entry.readers = 0;
            let expires_at = entry.expires_at;
            cache
                .expirations
                .insert((expires_at, self.key.clone(), self.queue.to_owned()));
        }
        answer
    }
}

impl Drop for MembershipRead<'_> {
    fn drop(&mut self) {
        if self.cell.initialized() {
            return;
        }
        let mut cache = self.cache.lock().expect("membership cache lock poisoned");
        let Some(entry) = cache
            .versions
            .get_mut(self.key)
            .and_then(|version| version.queues.get_mut(self.queue))
            .filter(|entry| Arc::ptr_eq(&entry.result, &self.cell) && !self.cell.initialized())
        else {
            return;
        };
        // If the initializer is cancelled, another waiter can finish the
        // read. The last cancellation must free the unindexed slot.
        entry.readers -= 1;
        if entry.readers == 0 {
            cache.remove_queue(self.key, self.queue);
        }
    }
}

struct ReactivationPermit {
    cache: Arc<Mutex<MembershipCache>>,
    key: VersionKey,
    released: bool,
}

impl ReactivationPermit {
    fn needs_another_attempt(&mut self, generation: Option<u64>) -> bool {
        let mut cache = self.cache.lock().expect("membership cache lock poisoned");
        if let Some(generation) = generation
            && let Some(version) = cache.versions.get_mut(&self.key)
        {
            version.reactivated = version.reactivated.max(generation);
        }
        // A no-op can read DRAINING before a waiting start sees a newer
        // DRAINED generation. Keep the reservation for one further check
        // in the same task if the attempt did not cover all waiting starts.
        // Deciding and releasing under this lock closes the race with a
        // start committing just as the task finishes. A failed attempt
        // covers nothing and retries only for a separate waiting request
        // (service/worker/workerdeployment/version_workflow.go:1200-1212,1343-1350
        // and service/worker/workerdeployment/client.go:2075-2082,2114-2122 @ v1.32.0).
        let waiting = cache
            .in_flight
            .get_mut(&self.key)
            .expect("owned reservation");
        if waiting.unchecked || waiting.newest_generation > generation.unwrap_or_default() {
            *waiting = WaitingStarts::default();
            return true;
        }
        cache.in_flight.remove(&self.key);
        self.released = true;
        false
    }
}

impl Drop for ReactivationPermit {
    fn drop(&mut self) {
        // Cancellation abandons the attempt without consuming eligibility.
        // After normal release a different task may already own this version.
        if !self.released {
            self.cache
                .lock()
                .expect("membership cache lock poisoned")
                .in_flight
                .remove(&self.key);
        }
    }
}

/// The admission decision travels with the request until commit. A generation
/// belongs only to the deployment that supplied the membership observation
/// (common/worker_versioning/worker_versioning.go:711-748 @ v1.32.0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionReactivation {
    /// Admission saw an active, draining or already covered version.
    Skip,
    /// No membership check supplied a generation for the committed pin.
    Unchecked,
    /// The target was idle at this deployment generation.
    Observed(u64),
}

/// Membership and eligibility come from one snapshot even when the queue
/// entry expires before the start commits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CachedMembership {
    /// A negative observation refuses the start even if the deployment exists.
    pub(crate) present: bool,
    /// Only an idle version permits a post-commit attempt.
    pub(crate) reactivation: VersionReactivation,
}

impl CachedMembership {
    fn after_reactivation(mut self, covered: u64) -> Self {
        if let VersionReactivation::Observed(generation) = self.reactivation
            && generation <= covered
        {
            self.reactivation = VersionReactivation::Skip;
        }
        self
    }
}

/// Only inactive and drained versions can enter draining on a new pin
/// (service/worker/workerdeployment/version_workflow.go:161-182 @ v1.32.0).
fn can_reactivate(status: WorkerDeploymentVersionStatus) -> bool {
    matches!(
        status,
        WorkerDeploymentVersionStatus::Drained | WorkerDeploymentVersionStatus::Inactive
    )
}

#[derive(Clone, Copy, Debug)]
enum RoutingChange<'a> {
    Current(Option<&'a WorkerDeploymentVersionKey>),
    Ramping(Option<&'a WorkerDeploymentVersionKey>, f32),
}

impl<'a> RoutingChange<'a> {
    fn changes_route(self, config: &StoredRoutingConfig) -> bool {
        match self {
            Self::Current(target) => config.current_version.as_ref() != target,
            Self::Ramping(target, percentage) => {
                config.ramping_version.as_ref() != target
                    || config.ramping_to_unversioned != (target.is_none() && percentage > 0.0)
                    || config.ramping_version_percentage != percentage
            }
        }
    }

    // An unset ramp has no target. A positive percentage with no build
    // targets unversioned workers and can collide with unversioned current.
    // service/frontend/workflow_handler.go:4129-4151 and
    // service/worker/workerdeployment/workflow.go:806-811 @ v1.32.0
    fn target(
        self,
        config: &StoredRoutingConfig,
    ) -> Result<Option<&'a WorkerDeploymentVersionKey>, RegistryError> {
        match self {
            Self::Ramping(target, percentage)
                if target == config.current_version.as_ref()
                    && (target.is_some() || percentage > 0.0) =>
            {
                let version = target.map_or_else(
                    || UNVERSIONED_VERSION_SENTINEL.to_owned(),
                    |v| format_legacy_version_string(&v.deployment_name, &v.build_id),
                );
                Err(RegistryError::FailedPrecondition(format!(
                    "requested ramping version {version} is already current"
                )))
            }
            Self::Current(target) | Self::Ramping(target, _) => Ok(target),
        }
    }
}

#[cfg(feature = "conformance")]
fn drainage_refresh_interval() -> Duration {
    crate::conformance::reads()
        .get_duration("matching.wv.VersionDrainageStatusRefreshInterval")
        .and_then(|value| Duration::try_from(value).ok())
        .unwrap_or(DRAINAGE_REFRESH_INTERVAL)
}

#[derive(Default)]
struct RoutingCache {
    namespaces: HashMap<NamespaceId, NamespaceRouting>,
    next_sweep: Option<Instant>,
    sequence: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RoutingSource {
    WorkflowRoot,
    Parent,
}

// Only the owner performs I/O. Dropping its future completes this attempt
// before a joiner can start another one, even if a write detached the read.
struct RoutingLoad {
    cache: Arc<Mutex<RoutingCache>>,
    namespace_id: NamespaceId,
    sequence: u64,
    result: watch::Sender<Option<Arc<RoutingSnapshot>>>,
    snapshot: Option<Arc<RoutingSnapshot>>,
}

impl RoutingLoad {
    async fn fetch(
        mut self,
        repository: Arc<dyn WorkerDeploymentRepository>,
        invalidated: CancellationToken,
    ) {
        let namespace_id = self.namespace_id;
        match repository.list_all_for_namespace(namespace_id).await {
            Ok(mut records) => {
                records.sort_by(|a, b| a.name.cmp(&b.name));
                self.snapshot = Some(Arc::new(RoutingSnapshot {
                    sequence: self.sequence,
                    expires: Instant::now() + ROUTING_CACHE_TTL,
                    invalidated,
                    records: Arc::from(records),
                }));
            }
            Err(error) => {
                tracing::warn!(?namespace_id, %error, "Failed to load task queue routing");
            }
        }
    }
}

impl Drop for RoutingLoad {
    fn drop(&mut self) {
        let mut cache = self.cache.lock().expect("routing cache lock poisoned");
        if let Some(entry) = cache.namespaces.get_mut(&self.namespace_id) {
            let now = Instant::now();
            // A detached success is evidence of routing delivered before
            // the write. Retain it in admission order, with its cancelled
            // token, so a later failed propagation cannot roll back further.
            if let Some(snapshot) = &self.snapshot
                && entry
                    .last_good
                    .as_ref()
                    .is_none_or(|old| snapshot.newer_than(old))
            {
                entry.last_good = Some(snapshot.clone());
                entry.remember_routed(&snapshot.records);
                if let Some(delivery) = entry.first_delivery.take() {
                    delivery.cancel();
                }
            }
            // A write clears the load before a replacement is admitted.
            // A detached failure or cancellation must neither restore the
            // old delay in that gap nor set a delay for a newer read.
            if entry.load.is_some() && entry.last_admitted == self.sequence {
                entry.load = None;
                entry.idle_until = Some(now + ROUTING_IDLE_TIMEOUT);
                if self.snapshot.is_some() {
                    entry.retry_at = None;
                    entry.initializing = None;
                } else {
                    entry.retry_at = Some(now + ROUTING_CACHE_TTL);
                }
            }
        }
        drop(cache);
        self.result.send_replace(self.snapshot.take());
    }
}

/// What a write adds to a deployment whose record has no routes
/// ([`DeploymentRegistry::seed_queue_routes`]).
#[derive(Clone, Copy)]
struct SeededRoutes {
    queue_count: usize,
    /// The record had routes before.
    lost: bool,
}

#[derive(Default)]
struct NamespaceRouting {
    idle_until: Option<Instant>,
    retry_at: Option<Instant>,
    last_good: Option<Arc<RoutingSnapshot>>,
    last_admitted: u64,
    load: Option<watch::Receiver<Option<Arc<RoutingSnapshot>>>>,
    initializing: Option<Arc<OnceCell<Arc<RoutingSnapshot>>>>,
    first_delivery: Option<CancellationToken>,
    invalidated: CancellationToken,
    /// The deployments that a listing has shown with routes for their queues. No
    /// write of this release takes the route from a queue that a version still
    /// serves, so a record that later has none has lost them
    /// ([`DeploymentRegistry::seed_queue_routes`]). It holds only names of the
    /// last listing, and goes with this entry.
    routed: HashSet<DeploymentName>,
}

impl NamespaceRouting {
    fn fallback(&self, source: RoutingSource) -> Option<Arc<RoutingSnapshot>> {
        // Matching installs writes at the workflow root and serves children
        // from memory. We need a complete listing because another node can
        // change which deployments serve a queue. Only children can keep
        // using pre-write routing while storage prevents propagation.
        // service/matching/user_data_manager.go:193-214,320-350,517-520,560-576,861-865,
        // service/matching/task_queue_partition_manager.go:2144-2156,2451-2457 @ v1.32.0
        self.last_good
            .as_ref()
            .filter(|snapshot| source == RoutingSource::Parent || !snapshot.invalidated())
            .cloned()
    }

    fn invalidate(&mut self) {
        // The next caller can start a shared read without inheriting
        // a delay or joining a load that predates the write.
        self.retry_at = None;
        self.invalidated.cancel();
        self.invalidated = CancellationToken::new();
        self.load = None;
        self.initializing = None;
    }

    /// Add the deployments with routes in `records`, a whole listing in the order
    /// of names, and drop those that are gone. One that is listed without routes
    /// stays: the next write is to say that it has lost them.
    fn remember_routed(&mut self, records: &[StoredWorkerDeployment]) {
        self.routed.retain(|name| {
            let listed = records.binary_search_by(|record| record.name.cmp(name));
            listed.is_ok()
        });
        for record in records {
            if !record.queue_routing.is_empty() && !self.routed.contains(&record.name) {
                self.routed.insert(record.name.clone());
            }
        }
    }

    fn active(&self, now: Instant) -> bool {
        // A watcher can still need the last delivery after an unusually
        // long pause. A cancelled initializer without waiters holds no lease.
        self.idle_until.is_some_and(|until| now < until)
            || self.load.is_some()
            || self
                .initializing
                .as_ref()
                .is_some_and(|init| Arc::strong_count(init) > 1)
            || self
                .last_good
                .as_ref()
                .is_some_and(|snapshot| Arc::strong_count(snapshot) > 1)
    }
}

/// One complete listing serves every queue type. Its age determines when to
/// look for changes, never whether already queued work can be handed out
/// (service/matching/task_queue_partition_manager.go:1116-1156 @ v1.32.0).
#[derive(Debug)]
pub(crate) struct RoutingSnapshot {
    sequence: u64,
    expires: Instant,
    invalidated: CancellationToken,
    records: Arc<[StoredWorkerDeployment]>,
}

impl RoutingSnapshot {
    /// Two reads can finish at the same clock tick across a local write.
    pub(crate) fn newer_than(&self, other: &Self) -> bool {
        self.sequence > other.sequence
    }

    /// This listing's place among the registry's, in the order that they were
    /// admitted: a later one has seen every local write that this one has.
    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    /// A local write overtook this listing. Existing readers can finish
    /// with it, but a watcher must wait for a current answer.
    pub(crate) fn invalidated(&self) -> bool {
        self.invalidated.is_cancelled()
    }

    /// Cancellation is sticky, including a write between selection and
    /// enqueue. A remote write needs a successful timed refresh.
    pub(crate) async fn changed(&self) {
        tokio::select! {
            _ = self.invalidated.cancelled() => {}
            _ = tokio::time::sleep_until(self.expires) => {}
        }
    }

    /// Nexus uses the same selection as workflow and activity queues but
    /// only Nexus memberships count (service/matching/task_queue_partition_manager.go:1118-1128 @ v1.32.0).
    pub(crate) fn nexus_routing(&self, queue: &str) -> StoredRoutingConfig {
        self.routing(queue, DeploymentTaskQueueType::Nexus)
            .unwrap_or_default()
    }

    /// Dispatch and notification use the queue's winners even on a run
    /// pinned to a different deployment. The directive applies afterwards.
    /// service/matching/task_queue_partition_manager.go:2156-2172,2198-2209 @ v1.32.0
    pub(crate) fn workflow_routing(&self, queue: &str) -> StoredRoutingConfig {
        self.routing(queue, DeploymentTaskQueueType::Workflow)
            .unwrap_or_default()
    }

    /// Auto-upgrade and independent activities use this queue's own split.
    /// service/matching/task_queue_partition_manager.go:2144-2165,2186-2196 @ v1.32.0
    pub(crate) fn activity_routing(&self, queue: &str) -> StoredRoutingConfig {
        self.routing(queue, DeploymentTaskQueueType::Activity)
            .unwrap_or_default()
    }

    /// The versions whose workers have polled an activity queue. A pinned run
    /// keeps its activities on its pin only if the pin is one of them; otherwise
    /// they follow the queue's own split
    /// (service/matching/task_queue_partition_manager.go:2144-2165 @ v1.32.0).
    pub(crate) fn activity_versions(&self, queue: &str) -> BTreeSet<WorkerDeploymentVersionKey> {
        let queue = VersionTaskQueue {
            name: task_queue_family_name(queue).to_owned(),
            task_queue_type: DeploymentTaskQueueType::Activity,
        };
        self.records
            .iter()
            .flat_map(|record| {
                record
                    .versions
                    .iter()
                    .filter(|(_, version)| version.polled_task_queues.contains(&queue))
                    .map(|(build_id, _)| WorkerDeploymentVersionKey {
                        deployment_name: record.name.clone(),
                        build_id: build_id.clone(),
                    })
            })
            .collect()
    }

    /// Whether `version` is one of [`Self::activity_versions`].
    pub(crate) fn serves_activities(
        &self,
        queue: &str,
        version: &tokeira_kernel::WorkerDeploymentVersionRef,
    ) -> bool {
        self.records
            .iter()
            .find(|record| record.name.0 == version.deployment_name)
            .is_some_and(|record| {
                serves_queue(
                    record,
                    &BuildId(version.build_id.clone()),
                    &VersionTaskQueue {
                        name: task_queue_family_name(queue).to_owned(),
                        task_queue_type: DeploymentTaskQueueType::Activity,
                    },
                )
            })
    }

    fn routing(&self, queue: &str, kind: DeploymentTaskQueueType) -> Option<StoredRoutingConfig> {
        queue_routing(
            &self.records,
            &VersionTaskQueue {
                name: task_queue_family_name(queue).to_owned(),
                task_queue_type: kind,
            },
        )
    }
}

/// Runtime owner for Worker Deployment registry state.
#[derive(Clone)]
pub struct DeploymentRegistry {
    shutdown: Option<crate::RuntimeShutdownHandle>,
    identities: Arc<dyn tokeira_types::IdentitySource>,
    repository: Arc<dyn WorkerDeploymentRepository>,
    shared_forms: SharedFormsHandle,
    run_repository: Option<Arc<dyn RunRepository>>,
    worker_registry: WorkerRegistry,
    clock: Arc<dyn Clock>,
    membership_cache: Arc<Mutex<MembershipCache>>,
    routing_cache: Arc<Mutex<RoutingCache>>,
    registrations: Arc<registration::Registrations>,
    /// Cancelled by [`Self::stop_polls`], and shared by every clone.
    polls_stopped: CancellationToken,
    worker_compute: Arc<OnceLock<WorkerComputeReconciler>>,
    worker_compute_reconcile_sink: Arc<Mutex<Arc<dyn WorkerComputeReconcileSink>>>,
    peer_poll_records: Arc<OnceLock<Arc<dyn PeerPollRecords>>>,
}

impl DeploymentRegistry {
    /// Share request-id allocation with the stack that owns this registry.
    pub fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    pub fn new(
        repository: Arc<dyn WorkerDeploymentRepository>,
        worker_registry: WorkerRegistry,
    ) -> Self {
        Self::with_clock(repository, worker_registry, system_clock())
    }

    pub fn with_clock(
        repository: Arc<dyn WorkerDeploymentRepository>,
        worker_registry: WorkerRegistry,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            shutdown: None,
            identities: Arc::new(tokeira_types::RandomIdentities),
            repository,
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
            run_repository: None,
            worker_registry,
            clock,
            membership_cache: Arc::default(),
            routing_cache: Arc::default(),
            registrations: Arc::default(),
            polls_stopped: CancellationToken::new(),
            worker_compute: Arc::default(),
            worker_compute_reconcile_sink: Arc::new(Mutex::new(Arc::new(
                DisabledWorkerComputeSink,
            ))),
            peer_poll_records: Arc::default(),
        }
    }

    pub fn with_repositories(
        repository: Arc<dyn WorkerDeploymentRepository>,
        run_repository: Arc<dyn RunRepository>,
        worker_registry: WorkerRegistry,
    ) -> Self {
        Self::with_clock_and_repositories(
            repository,
            run_repository,
            worker_registry,
            system_clock(),
        )
    }

    pub fn with_clock_and_repositories(
        repository: Arc<dyn WorkerDeploymentRepository>,
        run_repository: Arc<dyn RunRepository>,
        worker_registry: WorkerRegistry,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            shutdown: None,
            identities: Arc::new(tokeira_types::RandomIdentities),
            repository,
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
            run_repository: Some(run_repository),
            worker_registry,
            clock,
            membership_cache: Arc::default(),
            routing_cache: Arc::default(),
            registrations: Arc::default(),
            polls_stopped: CancellationToken::new(),
            worker_compute: Arc::default(),
            worker_compute_reconcile_sink: Arc::new(Mutex::new(Arc::new(
                DisabledWorkerComputeSink,
            ))),
            peer_poll_records: Arc::default(),
        }
    }

    pub fn worker_registry(&self) -> &WorkerRegistry {
        &self.worker_registry
    }

    pub fn now(&self) -> OffsetDateTime {
        self.clock.now()
    }

    /// Install once at startup so all registry clones use the same controller
    /// repository and endpoint registry, even on nodes without background tasks.
    pub fn set_worker_compute_reconciler(&self, reconciler: WorkerComputeReconciler) {
        self.worker_compute
            .set(reconciler)
            .expect("worker compute installed only once");
    }

    /// Share the non-blocking controller reconciliation sink with registry clones.
    pub fn set_worker_compute_reconcile_sink(&self, sink: Arc<dyn WorkerComputeReconcileSink>) {
        *self
            .worker_compute_reconcile_sink
            .lock()
            .expect("worker-compute reconcile-sink lock poisoned") = sink;
    }

    /// Determine whether a pinned workflow query has no eligible worker.
    ///
    /// A drained version is blackholed when it has no recent workflow poller of
    /// its own on this task queue. Activity and Nexus pollers, pollers on a
    /// sibling task queue and pollers of another version cannot answer the query.
    ///
    /// v1.32.0 also fails such a query at once, but only when the queue has no
    /// recent workflow poller at all, of any version or none
    /// (`GetAllPollerInfo` and `checkQueryBlackholed`,
    /// service/matching/task_queue_partition_manager.go:1175-1197,2418-2449 @ v1.32.0).
    /// Otherwise the query waits for a worker of its version, until just before
    /// its deadline (service/matching/pri_matcher.go:445-480 @ v1.32.0).
    ///
    /// Tokeira's check is narrower on purpose. v1.32.0's message says that the
    /// version "is drained and has no pollers to answer the query"
    /// (service/matching/physical_task_queue_manager.go:120 @ v1.32.0). That is
    /// true here whatever polls for other versions, so the caller is told at
    /// once instead of after its deadline.
    pub async fn pinned_query_is_blackholed(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        deployment_name: &str,
        build_id: &str,
    ) -> Result<bool, RegistryError> {
        let key = DeploymentKey {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
        };
        self.refresh_due_deployment_drainage(&key).await?;
        let Some(deployment) = self
            .repository
            .load_deployment(&key)
            .await
            .map_err(RegistryError::from_storage_error)?
        else {
            return Ok(false);
        };
        let Some(version) = deployment.versions.get(&BuildId(build_id.to_string())) else {
            return Ok(false);
        };
        if version.status != WorkerDeploymentVersionStatus::Drained {
            return Ok(false);
        }

        let polled_here = self
            .worker_registry
            .has_recent_poller_for_deployment_version_on_task_queue(
                namespace_id,
                &DeploymentId(deployment_name.to_string()),
                &RuntimeBuildId(build_id.to_string()),
                Some(task_queue),
                Some(WorkerTaskClass::Workflow),
                self.clock.now(),
                active_poller_window(),
            );
        if polled_here {
            return Ok(false);
        }
        // This runs on the run's home, which need not be the queue's.
        let Some(records) = self.peer_poll_records.get() else {
            return Ok(true);
        };
        let polls = records
            .recently_polled(
                namespace_id,
                &key.deployment_name,
                &BTreeSet::from([version.build_id.clone()]),
                &BTreeSet::from([VersionTaskQueue {
                    name: task_queue.0.clone(),
                    task_queue_type: DeploymentTaskQueueType::Workflow,
                }]),
            )
            .await;
        // Without an answer the query goes on: a worker may be there to take it,
        // and if none is, it ends at its own deadline.
        Ok(polls == PeerPolls::default())
    }

    /// Child admission must distinguish an absent queue from a failed lookup.
    /// Only the former can produce a terminal failure on the parent.
    pub(crate) async fn child_membership(
        &self,
        namespace_id: NamespaceId,
        queue: &TaskQueueName,
        version: &tokeira_kernel::WorkerDeploymentVersionRef,
    ) -> Result<CachedMembership, RegistryError> {
        self.version_membership_with_ttl(
            namespace_id,
            &queue.0,
            &version.deployment_name,
            &version.build_id,
            version_membership_cache_ttl(),
        )
        .await
    }

    /// Reject a missing workflow queue and retain the observed generation
    /// for reactivation after commit. Positive and negative answers share
    /// the membership TTL, including the skip decision
    /// (common/worker_versioning/worker_versioning.go:711-748 @ v1.32.0).
    pub async fn validate_pinned_workflow_version(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        deployment_name: &str,
        build_id: &str,
    ) -> Result<VersionReactivation, RegistryError> {
        let membership = self
            .version_membership_with_ttl(
                namespace_id,
                task_queue,
                deployment_name,
                build_id,
                version_membership_cache_ttl(),
            )
            .await?;
        membership_result(
            membership.present,
            deployment_name,
            build_id,
            task_queue_family_name(task_queue),
        )?;
        Ok(membership.reactivation)
    }

    /// Return whether a Version owns a workflow task-queue family.
    ///
    /// Continue-as-New uses absence as a normal non-inheritance decision,
    /// unlike explicit pinned admission, which maps it to FAILED_PRECONDITION.
    /// Both paths share v1.32.0's positive/negative membership cache so their
    /// observations have the same staleness window.
    pub(crate) async fn version_has_workflow_task_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        deployment_name: &str,
        build_id: &str,
    ) -> Result<bool, RegistryError> {
        self.version_membership_with_ttl(
            namespace_id,
            task_queue,
            deployment_name,
            build_id,
            version_membership_cache_ttl(),
        )
        .await
        .map(|membership| membership.present)
    }

    async fn version_membership_with_ttl(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        deployment_name: &str,
        build_id: &str,
        cache_ttl: Duration,
    ) -> Result<CachedMembership, RegistryError> {
        let task_queue = task_queue_family_name(task_queue);
        let key = VersionKey {
            namespace_id,
            deployment_name: deployment_name.to_owned(),
            build_id: build_id.to_owned(),
        };
        let now = self.clock.now();
        let lookup = self
            .membership_cache
            .lock()
            .expect("membership cache lock poisoned")
            .observe(&key, task_queue, now, cache_ttl);
        let cell = match lookup {
            MembershipLookup::Cached(answer) => return Ok(answer),
            MembershipLookup::Read(cell) => cell,
        };
        let read = MembershipRead {
            cache: &self.membership_cache,
            key: &key,
            queue: task_queue,
            cell,
        };
        let membership = read
            .cell
            .get_or_init(|| async {
                let deployment_key = DeploymentKey {
                    namespace_id,
                    deployment_name: DeploymentName(deployment_name.to_owned()),
                };
                let record = match self.repository.load_deployment(&deployment_key).await {
                    Ok(record) => record,
                    Err(error) => {
                        // Detach the failed cell before publishing its error. Existing
                        // waiters own the cell and all receive that error, while a
                        // new admission can retry. A late failure must leave
                        // any replacement for the same key intact.
                        let mut cache = self
                            .membership_cache
                            .lock()
                            .expect("membership cache lock poisoned");
                        if cache
                            .versions
                            .get(&key)
                            .and_then(|version| version.queues.get(task_queue))
                            .is_some_and(|entry| Arc::ptr_eq(&entry.result, &read.cell))
                        {
                            cache.remove_queue(&key, task_queue);
                        }
                        return Err(RegistryError::from_storage_error(error));
                    }
                };
                let version = record
                    .as_ref()
                    .and_then(|deployment| deployment.versions.get(&BuildId(build_id.to_owned())));
                // One observation supplies both decisions. A later status read could
                // reactivate a version that was still current when the write was admitted.
                Ok(CachedMembership {
                    present: version.is_some_and(|version| {
                        version.polled_task_queues.iter().any(|polled| {
                            polled.name == task_queue
                                && polled.task_queue_type == DeploymentTaskQueueType::Workflow
                        })
                    }),
                    reactivation: match (record.as_ref(), version) {
                        (Some(record), Some(version)) if can_reactivate(version.status) => {
                            VersionReactivation::Observed(record.conflict_token.generation())
                        }
                        _ => VersionReactivation::Skip,
                    },
                })
            })
            .await
            .clone()?;
        Ok(read.finish(membership))
    }

    #[cfg(test)]
    async fn validate_pinned_workflow_version_with_ttl(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        deployment_name: &str,
        build_id: &str,
        cache_ttl: Duration,
    ) -> Result<(), RegistryError> {
        let membership = self
            .version_membership_with_ttl(
                namespace_id,
                task_queue,
                deployment_name,
                build_id,
                cache_ttl,
            )
            .await?;
        membership_result(
            membership.present,
            deployment_name,
            build_id,
            task_queue_family_name(task_queue),
        )
    }

    /// Follow the process's one answer about which forms of shared data it may
    /// write. A registry that isn't given it writes every form of this release.
    #[must_use]
    pub fn with_shared_forms(mut self, shared_forms: SharedFormsHandle) -> Self {
        self.shared_forms = shared_forms;
        self
    }

    /// Attach background writes to the owning runtime's cancellation and join boundary.
    pub(crate) fn with_shutdown(mut self, shutdown: crate::RuntimeShutdownHandle) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    /// Schedule best-effort reactivation after commit from within a Tokio runtime.
    /// Pass this request's admission decision for the committed target.
    /// Another queue read can finish first, even for the same queue.
    /// Each process runs at most one attempt at a time per version across queues
    /// (service/history/api/worker_versioning_util.go:41-61 @ v1.32.0).
    pub fn spawn_reactivation(
        &self,
        namespace_id: NamespaceId,
        deployment_name: String,
        build_id: String,
        reactivation: VersionReactivation,
    ) {
        if reactivation == VersionReactivation::Skip || !version_reactivation_enabled() {
            return;
        }
        let key = VersionKey {
            namespace_id,
            deployment_name,
            build_id,
        };
        {
            let mut cache = self
                .membership_cache
                .lock()
                .expect("membership cache lock poisoned");
            // A sibling may have covered this start before it committed.
            // Compare only the caller's observation. The current queue cell
            // can hold an older snapshot from a different admission
            // (service/worker/workerdeployment/client.go:2075-2082,2114-2122 @ v1.32.0).
            if let VersionReactivation::Observed(generation) = reactivation
                && cache
                    .versions
                    .get(&key)
                    .is_some_and(|version| generation <= version.reactivated)
            {
                return;
            }
            if let Some(waiting) = cache.in_flight.get_mut(&key) {
                if let VersionReactivation::Observed(generation) = reactivation {
                    waiting.newest_generation = waiting.newest_generation.max(generation);
                } else {
                    waiting.unchecked = true;
                }
                return;
            }
            cache
                .in_flight
                .insert(key.clone(), WaitingStarts::default());
        }
        let mut permit = ReactivationPermit {
            cache: self.membership_cache.clone(),
            key,
            released: false,
        };
        // Bound a stalled store by the same deadline as the history signal
        // this write represents (service/worker/workerdeployment/client.go:2114,
        // client/history/client_gen.go:1290-1302, client/client_bean.go:60 and
        // client/history/client.go:33-34,287-289 @ v1.32.0).
        let deadline = std::time::Duration::from_secs(30);
        let registry = self.clone();
        let task = async move {
            loop {
                let VersionKey {
                    namespace_id,
                    deployment_name,
                    build_id,
                } = &permit.key;
                let write = registry.reactivate_pinned_version_with_policy(
                    *namespace_id,
                    deployment_name,
                    build_id,
                    true,
                );
                let generation = match tokio::time::timeout(deadline, write).await {
                    Ok(Ok(generation)) => Some(generation),
                    Ok(Err(error)) => {
                        tracing::warn!(?namespace_id, %deployment_name, %build_id, %error, "version reactivation failed after commit");
                        None
                    }
                    Err(_) => {
                        tracing::warn!(?namespace_id, %deployment_name, %build_id, "version reactivation timed out after commit");
                        None
                    }
                };
                if !permit.needs_another_attempt(generation) {
                    break;
                }
            }
        };
        // Like the detached signal, an unfinished attempt is lost on shutdown
        // (service/history/api/worker_versioning_util.go:56-61 @ v1.32.0).
        self.spawn_until_shutdown(task);
    }

    fn spawn_until_shutdown(
        &self,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        if let Some(shutdown) = &self.shutdown {
            let cancel = shutdown.cancellation_token();
            shutdown.spawn(async move {
                // Waiting out a storage deadline could leave no time to
                // release shards. Dropping the owner releases its permit.
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {}
                    () = task => {}
                }
            })
        } else {
            tokio::spawn(task)
        }
    }

    /// Apply the admission decision to the target selected by the committed image.
    pub(crate) fn reactivate_override(
        &self,
        namespace_id: NamespaceId,
        value: Option<&tokeira_kernel::VersioningOverride>,
        reactivation: VersionReactivation,
    ) {
        if let Some(target) = value.and_then(tokeira_kernel::VersioningOverride::target) {
            self.spawn_reactivation(
                namespace_id,
                target.deployment_name.clone(),
                target.build_id.clone(),
                reactivation,
            );
        }
    }

    async fn reactivate_pinned_version_with_policy(
        &self,
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        enabled: bool,
    ) -> Result<u64, RegistryError> {
        if !enabled {
            return Ok(0);
        }
        // The durable status is the deduplication boundary. On a CAS loss
        // mutate_deployment reloads it, so another winner or deletion stops
        // this move, while a subsequent drain can be reactivated immediately
        // (service/worker/workerdeployment/version_workflow.go:161-182 and
        // service/worker/workerdeployment/client.go:2075-2098 @ v1.32.0).
        let deployment_key = DeploymentKey {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
        };
        let build_id = BuildId(build_id.to_string());
        self.mutate_deployment(&deployment_key, |loaded, changed_at| {
            let Some(record) = loaded else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            let Some(version) = record.versions.get(&build_id) else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            if !can_reactivate(version.status) {
                return Ok(RegistryMutation::Unchanged(()));
            }
            let mut next = record.clone();
            let version = next
                .versions
                .get_mut(&build_id)
                .expect("version presence checked above");
            version.status = WorkerDeploymentVersionStatus::Draining;
            version.drainage_info = Some(DrainageInfo {
                status: VersionDrainageStatus::Draining,
                last_changed_time: changed_at,
                last_checked_time: changed_at,
            });
            Ok(RegistryMutation::Put(next, ()))
        })
        .await
        // Unchanged returns the read token, Put the committed one. Generations
        // start at one and survive deletion, so absence covers no observation.
        .map(|commit| commit.conflict_token.map_or(0, ConflictToken::generation))
    }

    pub async fn create_deployment(
        &self,
        cmd: CreateDeployment,
    ) -> Result<DeploymentView, RegistryError> {
        let key = cmd.key();
        let commit = self
            .mutate_deployment(&key, |loaded, now| {
                if let Some(record) = loaded {
                    // A duplicate returns the deployment's current token, even after
                    // a later configuration change.
                    // service/worker/workerdeployment/client.go:1184-1192,1288-1292 @ v1.32.0
                    if request_id_matches(&record.create_request_ids, &cmd.request_id) {
                        return Ok(RegistryMutation::Unchanged(deployment_view(record)));
                    }
                    // A collision with a deployment created by a poll reports
                    // that origin to the operator.
                    // service/worker/workerdeployment/client.go:1295-1301 @ v1.32.0
                    if is_auto_created(record) {
                        return Err(RegistryError::AlreadyExistsAutoCreated);
                    }
                    return Err(RegistryError::AlreadyExists);
                }

                let record = StoredWorkerDeployment {
                    namespace_id: cmd.namespace_id,
                    name: cmd.deployment_name.clone(),
                    create_time: now,
                    queue_routing: Default::default(),
                    routing_config: StoredRoutingConfig::default(),
                    // Only explicit creation seeds the deployment modifier.
                    // service/worker/workerdeployment/client.go:1207-1215,1537-1545 @ v1.32.0
                    last_modifier_identity: cmd.identity.clone(),
                    manager_identity: None,
                    routing_config_update_state: RoutingConfigUpdateState::Completed,
                    versions: BTreeMap::new(),
                    conflict_token: ConflictToken::default(),
                    public_conflict_token: None,
                    create_request_ids: request_id_set(&cmd.request_id),
                };
                let view = deployment_view(&record);
                Ok(RegistryMutation::Put(record, view))
            })
            .await?;

        // A later Describe can observe a concurrent manager or routing change.
        // Return the token from this create or its request-ID replay instead.
        // service/worker/workerdeployment/workflow.go:538-552 @ v1.32.0
        let mut view = commit.value;
        view.conflict_token = commit
            .public_conflict_token
            .expect("creation establishes a deployment");
        Ok(view)
    }

    /// Apply the deployment client's registration under the deployment CAS.
    /// Matching calls [`Self::ensure_poll_registered`] for the queue-wide check
    /// and poll pacing. New memberships advance only the CAS generation.
    pub async fn register_polled_deployment(
        &self,
        cmd: RegisterPolledDeployment,
    ) -> Result<(), RegistryError> {
        self.register_worker(cmd, max_task_queue_families_per_version())
            .await
    }

    async fn register_worker(
        &self,
        mut cmd: RegisterPolledDeployment,
        max_task_queue_families: usize,
    ) -> Result<(), RegistryError> {
        if cmd.deployment_name.0.is_empty() || cmd.build_id.0.is_empty() {
            return Ok(());
        }
        // The client receives a family name even when a worker polled a partition.
        // service/matching/physical_task_queue_manager.go:820-822 @ v1.32.0
        cmd.task_queue = task_queue_family_name(&cmd.task_queue).to_string();
        let key = cmd.key();
        let auto_request_id = format!("{AUTO_CREATE_REQUEST_ID_PREFIX}{}", cmd.deployment_name.0);
        let max_versions = max_versions_per_deployment();
        self.mutate_with_pollers(&key, |loaded, now, pollers| {
            let task_queue = VersionTaskQueue {
                name: cmd.task_queue.clone(),
                task_queue_type: cmd.task_queue_type,
            };
            let mut next = loaded.cloned().unwrap_or_else(|| {
                auto_created_deployment(cmd.namespace_id, &cmd.deployment_name, now)
            });
            let new_version = !next.versions.contains_key(&cmd.build_id);
            if new_version {
                if next.versions.len() >= max_versions
                    && !try_delete_oldest_eligible_version(&mut next, pollers, now)
                {
                    return Err(RegistryError::RegistrationLimitReached(
                        version_limit_message(&cmd.deployment_name, &cmd.build_id, max_versions),
                    ));
                }
                next.versions.insert(
                    cmd.build_id.clone(),
                    auto_polled_version(&cmd, now, &auto_request_id),
                );
            }
            let version = next
                .versions
                .get_mut(&cmd.build_id)
                .expect("version admitted");
            // Only an exact repeat bypasses capacity. Refreshing its route
            // could deliver a ramp that deliberately skipped this queue.
            // service/worker/workerdeployment/version_workflow.go:694-705,774-790 @ v1.32.0
            if version.polled_task_queues.contains(&task_queue) {
                return Ok(RegistryMutation::Unchanged(Ok(())));
            }
            if task_queue_family_count(version) >= max_task_queue_families {
                let error = task_queue_limit_error(&cmd.task_queue, max_task_queue_families);
                // The deployment adds an inactive version before its queue validator
                // runs. At zero capacity that start (including any eviction) survives.
                // Report the refusal only after the conditional write wins.
                // service/worker/workerdeployment/workflow.go:678-693,720-750 @ v1.32.0
                return if new_version {
                    Ok(RegistryMutation::Put(next, Err(error)))
                } else {
                    Err(error)
                };
            }
            version.polled_task_queues.insert(task_queue.clone());
            if version.status == WorkerDeploymentVersionStatus::Created {
                version.status = WorkerDeploymentVersionStatus::Inactive;
            }
            // Even an inactive build delivers the full configuration on first
            // registration. The CAS retry reads it again if routing wins the race.
            // service/worker/workerdeployment/workflow.go:706-741 and
            // service/worker/workerdeployment/version_workflow.go:1531-1552 @ v1.32.0
            next.queue_routing
                .insert(task_queue, delivered_route(&next.routing_config));
            Ok(RegistryMutation::Put(next, Ok(())))
        })
        .await?
        .value
    }

    /// Apply a drainage-status update for one version, mirroring the
    /// `sync-drainage-status` signal handled by Temporal's version entity
    /// workflow (`service/worker/workerdeployment/version_workflow.go:120 @ v1.32.0`).
    ///
    /// Tokeira presents the version entity-workflow *surface* (callers can signal
    /// `temporal-sys-worker-deployment-version:<name>.<build>`), but backs it with
    /// registry state rather than a per-run workflow. The signal semantics are
    /// preserved here: a drainage update for a version that is currently Current or
    /// Ramping is ignored (it cannot be draining), and a `Drained` status also moves
    /// the version's lifecycle status to `Drained`. Absent deployment/version is a
    /// no-op, matching the signal's fire-and-forget delivery.
    pub async fn apply_version_drainage(
        &self,
        namespace_id: NamespaceId,
        deployment_name: DeploymentName,
        build_id: BuildId,
        status: VersionDrainageStatus,
    ) -> Result<(), RegistryError> {
        let key = DeploymentKey {
            namespace_id,
            deployment_name,
        };
        self.mutate_deployment(&key, |loaded, now| {
            let Some(record) = loaded else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            if !record.versions.contains_key(&build_id) {
                return Ok(RegistryMutation::Unchanged(()));
            }
            // A Current or Ramping version cannot be draining; the entity workflow
            // drops a late drainage signal in that case (`version_workflow.go:128`).
            let is_routing = matches!(
                &record.routing_config.current_version,
                Some(version) if version.build_id == build_id
            ) || matches!(
                &record.routing_config.ramping_version,
                Some(version) if version.build_id == build_id
            );
            if is_routing {
                return Ok(RegistryMutation::Unchanged(()));
            }

            let mut next = record.clone();
            let version = next
                .versions
                .get_mut(&build_id)
                .expect("version presence checked above");
            let unchanged = version
                .drainage_info
                .as_ref()
                .is_some_and(|info| info.status == status);
            if unchanged {
                return Ok(RegistryMutation::Unchanged(()));
            }
            version.drainage_info = Some(DrainageInfo {
                status,
                last_changed_time: now,
                last_checked_time: now,
            });
            if status == VersionDrainageStatus::Drained {
                version.status = WorkerDeploymentVersionStatus::Drained;
            }
            Ok(RegistryMutation::Put(next, ()))
        })
        .await
        .map(|_| ())
    }

    /// Partitions that fetch from a parent can keep their last delivery
    /// when propagation fails, including an explicitly empty listing.
    pub(crate) async fn routing_snapshot(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        self.routing_from(namespace_id, RoutingSource::Parent).await
    }

    /// A Nexus watcher needs the same post-write read as a workflow root.
    /// An invalidated delivery can serve a new arrival, but cannot redirect
    /// waiting tasks (service/matching/task_queue_partition_manager.go:1152-1156 @ v1.32.0).
    pub(crate) async fn routing_after_local_writes(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        self.routing_from(namespace_id, RoutingSource::WorkflowRoot)
            .await
    }

    /// The listing to go by once another node has decided otherwise than `doubted`
    /// says. A change that is stored on another node doesn't reach this one's
    /// listing until it expires or that node's notice arrives. Callers that doubt
    /// the same listing share one read.
    pub(crate) async fn routing_after(
        &self,
        namespace_id: NamespaceId,
        doubted: &RoutingSnapshot,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        {
            let mut cache = self
                .routing_cache
                .lock()
                .expect("routing cache lock poisoned");
            // While a refresh runs, and for a second after one has failed, callers get
            // the listing before it. That refresh can have read before the change, so
            // it can't settle the doubt either. A listing that has been overtaken needs
            // nothing more: its callers got it before that, so the read that replaces
            // it finds the change that they doubt it for.
            if let Some(entry) = cache.namespaces.get_mut(&namespace_id)
                && entry
                    .last_good
                    .as_ref()
                    .is_some_and(|held| held.sequence == doubted.sequence && !held.invalidated())
            {
                entry.invalidate();
            }
        }
        self.routing_after_local_writes(namespace_id).await
    }

    async fn routing_from(
        &self,
        namespace_id: NamespaceId,
        source: RoutingSource,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        tokio::time::timeout(
            MATCHING_CALL_TIMEOUT,
            self.read_routing(namespace_id, source),
        )
        .await
        .map_err(|_| RegistryError::RoutingTimedOut)?
    }

    async fn read_routing(
        &self,
        namespace_id: NamespaceId,
        source: RoutingSource,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        let (mut result, owner) = {
            let mut cache = self
                .routing_cache
                .lock()
                .expect("routing cache lock poisoned");
            let now = Instant::now();
            if cache.next_sweep.is_none_or(|next| now >= next) {
                cache.namespaces.retain(|_, entry| entry.active(now));
                cache.next_sweep = Some(now + ROUTING_CACHE_TTL);
            }
            let RoutingCache {
                namespaces,
                sequence,
                ..
            } = &mut *cache;
            let entry = namespaces.entry(namespace_id).or_default();
            entry.idle_until = Some(now + ROUTING_IDLE_TIMEOUT);
            if entry.retry_at.is_some_and(|at| now < at) {
                return entry
                    .fallback(source)
                    .ok_or(RegistryError::RoutingUnavailable);
            }
            if let Some(snapshot) = &entry.last_good
                && now < snapshot.expires
                && !snapshot.invalidated()
            {
                return Ok(snapshot.clone());
            }
            if let Some(load) = &entry.load {
                if let Some(snapshot) = entry.fallback(source) {
                    return Ok(snapshot);
                }
                (load.clone(), None)
            } else {
                // Order by admission so a late Nexus enqueue cannot undo
                // a redirect based on a read that started after a write.
                *sequence += 1;
                let (sender, receiver) = watch::channel(None);
                entry.last_admitted = *sequence;
                entry.load = Some(receiver.clone());
                let load = RoutingLoad {
                    cache: self.routing_cache.clone(),
                    namespace_id,
                    sequence: *sequence,
                    result: sender,
                    snapshot: None,
                };
                let fallback = match source {
                    RoutingSource::Parent => entry.last_good.clone(),
                    RoutingSource::WorkflowRoot => None,
                };
                (receiver, Some((load, entry.invalidated.clone(), fallback)))
            }
        };
        if let Some((load, invalidated, fallback)) = owner {
            let read = load.fetch(self.repository.clone(), invalidated);
            if source == RoutingSource::Parent && fallback.is_none() {
                // Nothing has been delivered here yet. The caller owns such a
                // read, and `wait_for_routing` hands the next one to a waiter.
                read.await;
            } else {
                // Take an immediately ready result, but transfer a pending read
                // intact, so that everyone who joined it still gets its answer
                // when this caller goes away. A dropped read counts as failed,
                // and for a second after that workflow roots would be refused.
                // In Matching too, the root loads its data in a task of its own.
                // Once independent of this request it needs its own matching
                // deadline to release the shared slot if storage hangs.
                // service/matching/user_data_manager.go:164-177,193-202,237-256,314-350
                // @ v1.32.0
                let mut read = Box::pin(tokio::time::timeout(MATCHING_CALL_TIMEOUT, read));
                tokio::select! {
                    biased;
                    _ = &mut read => {}
                    () = std::future::ready(()) => {
                        let task = self.spawn_until_shutdown(async move {
                            let _ = read.await;
                        });
                        // A child uses loaded data even when it initiates a parent
                        // fetch (service/matching/task_queue_partition_manager.go:2451-2457
                        // @ v1.32.0).
                        if let Some(snapshot) = fallback {
                            return Ok(snapshot);
                        }
                        // Wait for the task, not for `result` below: a watch channel
                        // wakes its waiters in random order, and a replayed schedule
                        // must take the same course each time.
                        let _ = task.await;
                    }
                }
            }
        }
        result.changed().await.expect("load publishes on drop");
        if let Some(snapshot) = result.borrow().clone() {
            return Ok(snapshot);
        }
        // Recheck after the await. A detached read may have delivered a
        // newer fallback since this attempt started. Each joiner applies
        // its own partition's rules to the shared failure.
        self.routing_cache
            .lock()
            .expect("routing cache lock poisoned")
            .namespaces
            .get(&namespace_id)
            .and_then(|entry| entry.fallback(source))
            .ok_or(RegistryError::RoutingUnavailable)
    }

    /// Non-owning partitions wait for their parent's first successful read.
    /// All callers share one retry timer and initializer. Dropping the caller
    /// driving it hands that role to another waiter without extending its
    /// deadline or leaving a background retry running. A caller with no
    /// budget cannot consume the first attempt after a local write.
    /// service/matching/user_data_manager.go:164-176,265-267,320-341,357-367,
    /// service/matching/task_queue_partition_manager.go:236-247,487-493 @ v1.32.0
    pub(crate) async fn wait_for_routing(
        &self,
        namespace_id: NamespaceId,
        budget: std::time::Duration,
    ) -> Result<Arc<RoutingSnapshot>, tokio::time::error::Elapsed> {
        if budget.is_zero() {
            // Tokio polls the inner future even at an expired deadline.
            // Produce Elapsed without polling a query and then dropping it.
            return tokio::time::timeout(budget, std::future::pending()).await;
        }
        tokio::time::timeout(
            budget.min(MATCHING_CALL_TIMEOUT),
            self.initialize_routing(namespace_id),
        )
        .await
    }

    async fn initialize_routing(&self, namespace_id: NamespaceId) -> Arc<RoutingSnapshot> {
        if let Ok(snapshot) = self.read_routing(namespace_id, RoutingSource::Parent).await {
            return snapshot;
        }
        let initializing = {
            let mut cache = self
                .routing_cache
                .lock()
                .expect("routing cache lock poisoned");
            let entry = cache.namespaces.entry(namespace_id).or_default();
            // A detached read can supply a child's first delivery too.
            if let Some(snapshot) = &entry.last_good {
                return snapshot.clone();
            }
            entry.initializing.get_or_insert_default().clone()
        };
        let snapshot = initializing
            .get_or_init(|| async {
                loop {
                    let retry = {
                        let mut cache = self
                            .routing_cache
                            .lock()
                            .expect("routing cache lock poisoned");
                        let entry = cache.namespaces.entry(namespace_id).or_default();
                        if let Some(snapshot) = &entry.last_good {
                            return snapshot.clone();
                        }
                        // Subscribe under the publication lock. A detached
                        // success leaves retry_at intact but must wake a
                        // child even if its deadline precedes the retry.
                        entry
                            .retry_at
                            .filter(|at| *at > Instant::now())
                            .map(|at| (at, entry.first_delivery.get_or_insert_default().clone()))
                    };
                    if let Some((at, delivery)) = retry {
                        tokio::select! {
                            () = delivery.cancelled() => {}
                            () = tokio::time::sleep_until(at) => {}
                        }
                        continue;
                    }
                    if let Ok(snapshot) =
                        self.read_routing(namespace_id, RoutingSource::Parent).await
                    {
                        return snapshot;
                    }
                }
            })
            .await
            .clone();
        // A detached success can finish initialization during a retry.
        // The cell would then hold a second reference to last_good forever,
        // looking like an active reader to the idle sweep. A write may have
        // installed a different initializer while we waited.
        let mut cache = self
            .routing_cache
            .lock()
            .expect("routing cache lock poisoned");
        if let Some(entry) = cache.namespaces.get_mut(&namespace_id)
            && entry
                .initializing
                .as_ref()
                .is_some_and(|cell| Arc::ptr_eq(cell, &initializing))
        {
            entry.initializing = None;
        }
        snapshot
    }

    /// Go by nothing that was read before now: a write of this node's, or one
    /// that another node tells of, has overtaken it.
    pub(crate) fn invalidate_routing(&self, namespace_id: NamespaceId) {
        let mut cache = self
            .routing_cache
            .lock()
            .expect("routing cache lock poisoned");
        if let Some(entry) = cache.namespaces.get_mut(&namespace_id) {
            entry.invalidate();
        }
    }

    /// Resolve the Worker Deployment versioning view for one task queue, as
    /// surfaced by `DescribeTaskQueue.versioning_info`.
    ///
    /// Each queue type reports the delivery that dispatch uses, including
    /// the percentage timestamp for an active ramp. A same-named queue of
    /// another type may have missed that delivery.
    /// A workflow root propagates a load error. Other partitions wait for
    /// initialization. The matching timeout bounds either path when the
    /// caller has no earlier deadline.
    /// service/matching/user_data_manager.go:164-176,258-275,
    /// service/matching/task_queue_partition_manager.go:1256-1282,
    /// service/matching/matching_engine.go:462-475,1593-1602 @ v1.32.0
    pub async fn task_queue_versioning(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        queue_type: DeploymentTaskQueueType,
    ) -> Result<Option<TaskQueueVersioningView>, RegistryError> {
        let family = task_queue_family_name(task_queue);
        let snapshot = if family != task_queue
            || matches!(
                queue_type,
                DeploymentTaskQueueType::Activity | DeploymentTaskQueueType::Nexus
            ) {
            self.wait_for_routing(namespace_id, MATCHING_CALL_TIMEOUT)
                .await
                .map_err(|_| RegistryError::RoutingTimedOut)?
        } else {
            self.routing_after_local_writes(namespace_id).await?
        };
        Ok(snapshot.routing(task_queue, queue_type).map(|config| {
            let ramping = config.ramping_version.is_some() || config.ramping_to_unversioned;
            TaskQueueVersioningView {
                update_time: config.current_version_changed_time.max(
                    ramping
                        .then_some(config.ramping_version_percentage_changed_time)
                        .flatten(),
                ),
                current_version: config.current_version,
                ramping_version: config.ramping_version,
                ramping_to_unversioned: config.ramping_to_unversioned,
                ramping_percentage: config.ramping_version_percentage,
            }
        }))
    }

    /// [`RoutingSnapshot::workflow_routing`] from the listing that a workflow
    /// queue may use now.
    pub(crate) async fn workflow_task_routing_config(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> Result<StoredRoutingConfig, RegistryError> {
        Ok(self
            .workflow_task_listing(namespace_id, task_queue)
            .await?
            .workflow_routing(task_queue))
    }

    /// The listing that a workflow queue may use now.
    pub(crate) async fn workflow_task_listing(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> Result<Arc<RoutingSnapshot>, RegistryError> {
        let source = if task_queue_family_name(task_queue) == task_queue {
            RoutingSource::WorkflowRoot
        } else {
            RoutingSource::Parent
        };
        self.routing_from(namespace_id, source).await
    }

    /// [`Self::workflow_task_routing_config`] when this node already holds
    /// the answer: a listing that hasn't expired and that no local write has
    /// overtaken. `None` otherwise, and it never reads storage.
    ///
    /// A start asks while it holds its lane. A listing past its expiry could
    /// name the workers that another node has just routed away from, so the
    /// start then leaves its first task to publication, which refreshes it.
    pub(crate) fn loaded_workflow_task_routing(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> Option<StoredRoutingConfig> {
        let snapshot = {
            let cache = self
                .routing_cache
                .lock()
                .expect("routing cache lock poisoned");
            cache.namespaces.get(&namespace_id)?.last_good.clone()?
        };
        if Instant::now() >= snapshot.expires || snapshot.invalidated() {
            return None;
        }
        Some(snapshot.workflow_routing(task_queue))
    }

    /// [`RoutingSnapshot::activity_routing`] from the listing that an activity
    /// queue may use now. Production routes from the listing itself, which also
    /// says which versions serve the queue.
    #[cfg(test)]
    pub(crate) async fn activity_task_routing_config(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> Result<StoredRoutingConfig, RegistryError> {
        Ok(self
            .routing_snapshot(namespace_id)
            .await?
            .activity_routing(task_queue))
    }

    /// Load every version summary, failing if any controller cannot be read.
    pub async fn describe_deployment(
        &self,
        key: DeploymentKey,
    ) -> Result<DeploymentView, RegistryError> {
        self.refresh_due_deployment_drainage(&key).await?;
        let record = self
            .repository
            .load_deployment(&key)
            .await
            .map_err(RegistryError::from_storage_error)?
            .ok_or(RegistryError::NotFound)?;
        let mut view = deployment_view(&record);
        self.load_provider_checks(&mut view, false).await?;
        Ok(view)
    }

    /// Whether the namespace has a deployment with this name, from one point
    /// read of the store.
    ///
    /// For a call that may not write. [`Self::describe_deployment`] refreshes
    /// drainage, which can write the record, and reads the provider checks,
    /// whose store can fail for reasons that don't concern the name.
    ///
    /// A failed read returns the store's own error. It says nothing about the
    /// name, so the caller must not take it for `false`.
    pub async fn deployment_exists(&self, key: &DeploymentKey) -> anyhow::Result<bool> {
        Ok(self.repository.load_deployment(key).await?.is_some())
    }

    async fn load_provider_checks(
        &self,
        view: &mut DeploymentView,
        listing: bool,
    ) -> Result<(), RegistryError> {
        let Some(compute) = self.worker_compute.get() else {
            return Ok(());
        };
        // List exposes only these three summaries. Use the same latest-version
        // tie break as the wire projection and read overlapping builds once.
        let latest = view
            .versions
            .iter()
            .max_by_key(|version| version.record.create_time)
            .map(|version| version.build_id.clone());
        let routing = &view.routing_config;
        let builds: Vec<_> = view
            .versions
            .iter()
            .filter(|version| {
                !listing
                    || latest.as_ref() == Some(&version.build_id)
                    || [&routing.current_version, &routing.ramping_version]
                        .into_iter()
                        .flatten()
                        .any(|key| key.build_id == version.build_id)
            })
            .map(|version| version.build_id.0.as_str())
            .collect();
        if builds.is_empty() {
            return Ok(());
        }
        let mut checks = compute
            .load_provider_checks(
                &DeploymentKey {
                    namespace_id: view.namespace_id,
                    deployment_name: view.name.clone(),
                },
                &builds,
            )
            .await
            .map_err(RegistryError::from_storage_error)?;
        for version in &mut view.versions {
            // Deletion and eviction retain controller records. A new version
            // with the same build ID starts unchecked (service/worker/workerdeployment/util.go:449-473 @ v1.32.0).
            version.provider_check = checks
                .remove(&version.build_id.0)
                .filter(|check| check.version_create_time == version.record.create_time);
        }
        Ok(())
    }

    pub async fn delete_deployment(&self, cmd: DeleteDeployment) -> Result<(), RegistryError> {
        let key = cmd.key();
        // Delete runs its own CAS loop rather than `mutate_deployment` because it issues
        // a `delete_deployment` repository call (record removal) rather than a `put`.
        for _ in 0..MAX_CAS_ATTEMPTS {
            let Some(record) = self
                .repository
                .load_deployment(&key)
                .await
                .map_err(RegistryError::from_storage_error)?
            else {
                // Deleting an absent deployment is a success no-op, not NOT_FOUND
                // (`client.go:1155 @ v1.32.0`).
                return Ok(());
            };

            validate_supplied_conflict_token(cmd.conflict_token, record.public_conflict_token())?;
            if !record.versions.is_empty() {
                return Err(RegistryError::FailedPrecondition(
                    "worker deployment has versions".to_string(),
                ));
            }

            match self
                .repository
                .delete_deployment(&key, record.conflict_token)
                .await
                .map_err(RegistryError::from_storage_error)?
            {
                DeploymentCasResult::Applied { .. } => {
                    self.invalidate_routing(key.namespace_id);
                    return Ok(());
                }
                // Another writer advanced (or removed) the record between load and
                // delete; reload and re-evaluate against the fresh snapshot.
                DeploymentCasResult::Conflict | DeploymentCasResult::NotFound => continue,
                DeploymentCasResult::AlreadyExists => {
                    return Err(RegistryError::FailedPrecondition(
                        "delete unexpectedly observed an existing create conflict".to_string(),
                    ));
                }
            }
        }

        Err(RegistryError::ResourceExhausted(
            "worker deployment registry resource exhausted".to_string(),
        ))
    }

    /// Include checks for the latest, current and ramping summaries on this page.
    pub async fn list_deployments(
        &self,
        cmd: ListDeployments,
    ) -> Result<DeploymentPage, RegistryError> {
        let page_size = clamp_page_size(cmd.page_size);
        let after = decode_page_token(&cmd.next_page_token);
        // Over-fetch by one: the extra record (if present) signals there is another page
        // without a second round trip, and its presence is what produces a non-empty
        // continuation token below.
        let mut records = self
            .repository
            .list_deployments(cmd.namespace_id, after.as_ref(), page_size + 1)
            .await
            .map_err(RegistryError::from_storage_error)?;
        for record in &mut records {
            let key = DeploymentKey {
                namespace_id: record.namespace_id,
                deployment_name: record.name.clone(),
            };
            // A listing can keep a later deployment's prefix. Both the
            // drainage update and its reread need the full record, which
            // can also have changed form since the page was read.
            let refresh = async {
                self.refresh_due_deployment_drainage(&key).await?;
                self.repository
                    .load_deployment(&key)
                    .await
                    .map_err(RegistryError::from_storage_error)
            };
            match refresh.await {
                Ok(Some(refreshed)) => *record = refreshed,
                Ok(None)
                | Err(RegistryError::UnknownForm(UnknownStoredForm {
                    kind: "worker deployment suffix",
                    ..
                })) => {}
                Err(error) => return Err(error),
            }
        }
        let mut deployments: Vec<_> = records
            .iter()
            .take(page_size)
            .map(deployment_view)
            .collect();
        let next_page_token = if records.len() > page_size {
            deployments
                .last()
                .map(|deployment| encode_page_token(&deployment.name))
                .unwrap_or_default()
        } else {
            String::new()
        };

        for view in &mut deployments {
            self.load_provider_checks(view, true).await?;
        }
        deployments.shrink_to_fit();
        Ok(DeploymentPage {
            deployments,
            next_page_token,
        })
    }

    /// A committed initial compute configuration can be reconciled before the next sweep.
    pub async fn create_version(&self, cmd: CreateVersion) -> Result<(), RegistryError> {
        if cmd.deployment_name.0.is_empty() {
            return Err(RegistryError::InvalidArgument(
                "deployment name cannot be empty".to_string(),
            ));
        }
        if cmd.build_id.0.is_empty() {
            return Err(RegistryError::InvalidArgument(
                "deployment build ID cannot be empty".to_string(),
            ));
        }
        validate_compute_config_shape(&cmd.compute_config)?;

        let key = cmd.key();
        // Default an empty request_id to a generated UUID so the dedupe set always has a
        // stable key, matching the server-side defaulting in `workflow_handler.go:198 @
        // v1.32.0`.
        let effective_request_id = effective_request_id(&cmd.request_id, self.identities.as_ref());
        let max_versions = max_versions_per_deployment();
        let created = self
            .mutate_with_pollers(&key, |loaded, now, pollers| {
                // Versions are only created under an existing parent deployment — Temporal
                // uses plain update (not update-with-start) here, so a missing parent is
                // NOT_FOUND rather than an implicit deployment create
                // (`client.go:1304` + `util.go updateWorkflow @ v1.32.0`).
                let Some(record) = loaded else {
                    return Err(RegistryError::NotFound);
                };

                if let Some(existing) = record.versions.get(&cmd.build_id) {
                    if request_id_matches(&existing.create_request_ids, &cmd.request_id) {
                        return Ok(RegistryMutation::Unchanged(false));
                    }
                    return Err(RegistryError::AlreadyExists);
                }

                let mut next = record.clone();
                if next.versions.len() >= max_versions
                    && !try_delete_oldest_eligible_version(&mut next, pollers, now)
                {
                    return Err(RegistryError::RegistrationLimitReached(
                        version_limit_message(&cmd.deployment_name, &cmd.build_id, max_versions),
                    ));
                }
                let groups = cmd.compute_config.scaling_groups.values();
                self.check_metadata_is_text(record, groups.flat_map(compute_details))?;
                // Version writes leave the deployment modifier intact. An identity
                // copied up to the parent could turn a routing retry into a write.
                // service/worker/workerdeployment/workflow.go:627-635,650-663 and
                // service/worker/workerdeployment/version_workflow.go:424,471-474 @ v1.32.0
                next.versions.insert(
                    cmd.build_id.clone(),
                    StoredVersion {
                        build_id: cmd.build_id.clone(),
                        status: WorkerDeploymentVersionStatus::Created,
                        create_time: now,
                        routing_changed_time: None,
                        current_since_time: None,
                        ramping_since_time: None,
                        first_activation_time: None,
                        last_current_time: None,
                        last_deactivation_time: None,
                        ramp_percentage: 0.0,
                        drainage_info: None,
                        metadata: VersionMetadata::default(),
                        compute_config: cmd.compute_config.clone(),
                        last_modifier_identity: cmd.identity.clone(),
                        polled_task_queues: BTreeSet::new(),
                        create_request_ids: request_id_set(&effective_request_id),
                        compute_config_request_ids: BTreeSet::new(),
                    },
                );
                Ok(RegistryMutation::Put(next, true))
            })
            .await?
            .value;
        if created && !cmd.compute_config.scaling_groups.is_empty() {
            self.hint_compute_check(cmd.namespace_id, cmd.deployment_name, cmd.build_id, false)
                .await;
        }
        Ok(())
    }

    pub async fn describe_version(
        &self,
        cmd: DescribeVersion,
    ) -> Result<VersionView, RegistryError> {
        let Some(version) =
            resolve_version_selector(&cmd.deployment_name, cmd.build_id.as_ref(), &cmd.version)?
        else {
            return Err(RegistryError::NotFound);
        };

        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: version.deployment_name.clone(),
        };
        self.refresh_due_deployment_drainage(&key).await?;
        let record = self
            .repository
            .load_deployment(&key)
            .await
            .map_err(RegistryError::from_storage_error)?
            .ok_or(RegistryError::NotFound)?;
        let version_record = record
            .versions
            .get(&version.build_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(version_view_with_stats(
            &record.name,
            version_record,
            cmd.report_task_queue_stats,
        ))
    }

    // Each queue type needs the membership of inactive versions as well as the
    // two targets. Read the namespace once for all queues in a version describe.
    pub(crate) async fn stats_deployments(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Arc<[StoredWorkerDeployment]>, RegistryError> {
        Ok(self
            .routing_after_local_writes(namespace_id)
            .await?
            .records
            .clone())
    }

    /// The deployments this node last read for `namespace_id`, if it holds any.
    ///
    /// Never loads them, waits for a load or keeps them cached, so the poll path
    /// can call it for a hint. They may be out of date. Matching also decides
    /// with the user data it received last
    /// (service/matching/task_queue_partition_manager.go:1356-1386 @ v1.32.0).
    pub(crate) fn held_deployments(
        &self,
        namespace_id: NamespaceId,
    ) -> Option<Arc<[StoredWorkerDeployment]>> {
        let cache = self
            .routing_cache
            .lock()
            .expect("routing cache lock poisoned");
        let snapshot = cache.namespaces.get(&namespace_id)?.last_good.as_ref()?;
        Some(snapshot.records.clone())
    }

    /// An anonymous delete has one request identity for authorization and
    /// attribution, including across retries of the conditional write.
    pub async fn delete_version(&self, mut cmd: DeleteVersion) -> Result<(), RegistryError> {
        let Some(version) =
            resolve_version_selector(&cmd.deployment_name, cmd.build_id.as_ref(), &cmd.version)?
        else {
            return Ok(());
        };

        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: version.deployment_name.clone(),
        };
        // Only version deletion substitutes the request UUID. An empty
        // modifier would incorrectly let an anonymous routing retry bypass
        // token validation (service/worker/workerdeployment/client.go:1063-1070
        // and service/worker/workerdeployment/workflow.go:1182-1184,1213-1215,1305-1310 @ v1.32.0).
        if cmd.identity.is_empty() {
            cmd.identity = self.identities.next_uuid().to_string();
        }
        self.mutate_with_pollers(&key, |loaded, now, pollers| {
            // An absent version is an idempotent success before authorization.
            // service/worker/workerdeployment/client.go:1102-1105 and
            // service/worker/workerdeployment/workflow.go:1168-1184 @ v1.32.0
            let Some(record) = loaded else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            validate_supplied_conflict_token(cmd.conflict_token, record.public_conflict_token())?;
            let Some(version_record) = record.versions.get(&version.build_id) else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            validate_version_delete_preconditions(
                record,
                Some(&cmd.identity),
                version_record,
                &version,
                cmd.skip_drainage,
                pollers,
                now,
            )?;

            let mut next = record.clone();
            next.last_modifier_identity.clone_from(&cmd.identity);
            remove_version(&mut next, &version.build_id);
            Ok(RegistryMutation::Put(next, ()))
        })
        .await
        .map(|_| ())
    }

    /// Promote a target and clear its ramp atomically. Repeating the same
    /// target and modifier returns the existing token, even on a stale retry.
    pub async fn set_current_version(
        &self,
        cmd: SetCurrent,
    ) -> Result<SetCurrentOutcome, RegistryError> {
        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: cmd.deployment_name.clone(),
        };
        let target = routing_version_key(&cmd.deployment_name, cmd.build_id.as_ref())?;
        let (deployment, previous) = self
            .mutate_routing(
                &key,
                &cmd.identity,
                cmd.conflict_token,
                cmd.allow_no_pollers,
                cmd.ignore_missing_task_queues,
                RoutingChange::Current(target.as_ref()),
                |next, now| {
                    next.routing_config.current_version = target.clone();
                    next.routing_config.current_version_changed_time = Some(now);
                    next.routing_config.revision_number += 1;
                    next.routing_config.current_version_revision_number =
                        next.routing_config.revision_number;
                    // Promotion clears the ramp in this same revision. The unversioned
                    // sentinel also promotes, whereas an unset ramp has no target.
                    // service/worker/workerdeployment/workflow.go:1433-1447 @ v1.32.0
                    if next.routing_config.ramping_version == target
                        && (target.is_some() || next.routing_config.ramping_to_unversioned)
                    {
                        next.routing_config.ramping_version = None;
                        next.routing_config.ramping_to_unversioned = false;
                        next.routing_config.ramping_version_percentage = 0.0;
                        next.routing_config.ramping_version_changed_time = Some(now);
                        next.routing_config.ramping_version_percentage_changed_time = Some(now);
                        next.routing_config.ramping_version_revision_number =
                            next.routing_config.revision_number;
                    }
                },
            )
            .await?;

        Ok(SetCurrentOutcome {
            conflict_token: deployment.conflict_token,
            deployment,
            previous_current_version: previous.current_version.map(|v| v.build_id),
            previous_ramping_version: previous.ramping_version.map(|v| v.build_id),
        })
    }

    /// Change the ramp target or percentage. A new modifier alone rotates
    /// the token without advancing the revision seen by pinned workflows.
    pub async fn set_ramping_version(
        &self,
        cmd: SetRamping,
    ) -> Result<SetRampingOutcome, RegistryError> {
        if !(0.0..=100.0).contains(&cmd.ramping_percentage) {
            return Err(RegistryError::InvalidArgument(
                "ramping percentage must be in [0, 100]".to_string(),
            ));
        }

        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: cmd.deployment_name.clone(),
        };
        let target = routing_version_key(&cmd.deployment_name, cmd.build_id.as_ref())?;
        // An empty build ID clears the ramp at zero and targets unversioned
        // workers at a positive percentage.
        // service/frontend/workflow_handler.go:4129-4151 @ v1.32.0
        let to_unversioned = target.is_none() && cmd.ramping_percentage > 0.0;
        let (deployment, previous) = self
            .mutate_routing(
                &key,
                &cmd.identity,
                cmd.conflict_token,
                cmd.allow_no_pollers,
                cmd.ignore_missing_task_queues,
                RoutingChange::Ramping(target.as_ref(), cmd.ramping_percentage),
                |next, now| {
                    let ramping_changed = next.routing_config.ramping_version != target
                        || next.routing_config.ramping_to_unversioned != to_unversioned;
                    let unset_unversioned = next.routing_config.ramping_to_unversioned
                        && target.is_none()
                        && !to_unversioned;
                    next.routing_config.ramping_version = target.clone();
                    next.routing_config.ramping_to_unversioned = to_unversioned;
                    next.routing_config.ramping_version_percentage = cmd.ramping_percentage;
                    if ramping_changed {
                        next.routing_config.ramping_version_changed_time = Some(now);
                    }
                    // Matching orders ramps by the percentage timestamp, even when
                    // the same percentage moves to a different target.
                    // service/worker/workerdeployment/workflow.go:899-929 and
                    // common/worker_versioning/worker_versioning.go:1027-1035 @ v1.32.0
                    next.routing_config.ramping_version_percentage_changed_time = Some(now);
                    next.routing_config.revision_number += 1;
                    next.routing_config.ramping_version_revision_number =
                        next.routing_config.revision_number;
                    // Unsetting an unversioned ramp sends this revision to all
                    // queues of the current version. Moving the ramp to a build
                    // sends it through that build, which can serve fewer queues.
                    // service/worker/workerdeployment/workflow.go:996-1005,1063-1072,1090-1094,1120-1126 @ v1.32.0
                    if unset_unversioned {
                        next.routing_config.current_version_revision_number =
                            next.routing_config.revision_number;
                    }
                },
            )
            .await?;

        Ok(SetRampingOutcome {
            conflict_token: deployment.conflict_token,
            deployment,
            previous_ramping_version: previous.ramping_version.map(|v| v.build_id),
            previous_ramping_percentage: previous.ramping_version_percentage,
        })
    }

    pub async fn set_manager(&self, cmd: SetManager) -> Result<SetManagerOutcome, RegistryError> {
        if cmd.identity.is_empty() {
            return Err(RegistryError::InvalidArgument(
                "identity is required".to_string(),
            ));
        }
        let new_manager_identity = match cmd.new_manager_identity.clone() {
            // Resolve the oneof to a stored Option: an explicit empty string clears the
            // manager (None), `self=true` adopts the caller's identity, and an unset oneof
            // is INVALID_ARGUMENT.
            Some(NewManagerIdentity::ManagerIdentity(value)) if value.is_empty() => None,
            Some(NewManagerIdentity::ManagerIdentity(value)) => Some(value),
            Some(NewManagerIdentity::SelfIdentity) => Some(cmd.identity.clone()),
            None => {
                return Err(RegistryError::InvalidArgument(
                    "new_manager_identity is required".to_string(),
                ));
            }
        };

        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: cmd.deployment_name.clone(),
        };
        let commit = self
            .mutate_deployment(&key, |loaded, _now| {
                let Some(record) = loaded else {
                    return Err(RegistryError::NotFound);
                };
                // A repeat returns the observed token even when the caller supplied
                // an older one. A transfer does not require the existing manager.
                // service/worker/workerdeployment/workflow.go:1250-1258,1284-1299 and
                // service/worker/workerdeployment/client.go:309-322 @ v1.32.0
                let previous = record.manager_identity.clone();
                if previous == new_manager_identity && record.last_modifier_identity == cmd.identity
                {
                    return Ok(RegistryMutation::Unchanged((
                        deployment_view(record),
                        previous,
                    )));
                }
                validate_supplied_conflict_token(
                    cmd.conflict_token,
                    record.public_conflict_token(),
                )?;
                let mut next = record.clone();
                next.public_conflict_token = None;
                next.manager_identity.clone_from(&new_manager_identity);
                next.last_modifier_identity.clone_from(&cmd.identity);
                let view = deployment_view(&next);
                Ok(RegistryMutation::Put(next, (view, previous)))
            })
            .await?;

        let (mut deployment, previous_manager_identity) = commit.value;
        deployment.conflict_token = commit
            .public_conflict_token
            .expect("manager update requires an existing deployment");
        Ok(SetManagerOutcome {
            conflict_token: deployment.conflict_token,
            deployment,
            previous_manager_identity,
        })
    }

    pub async fn refresh_version_drainage(
        &self,
        namespace_id: NamespaceId,
        deployment_name: DeploymentName,
        build_id: BuildId,
    ) -> Result<VersionView, RegistryError> {
        let key = DeploymentKey {
            namespace_id,
            deployment_name: deployment_name.clone(),
        };
        self.refresh_deployment_drainage_for_versions(&key, BTreeSet::from([build_id.clone()]))
            .await?;
        self.describe_version(DescribeVersion {
            namespace_id,
            deployment_name,
            build_id: Some(build_id),
            version: String::new(),
            report_task_queue_stats: false,
        })
        .await
    }

    /// Store an admissible configuration independently of endpoint availability.
    pub async fn update_compute_config(
        &self,
        cmd: UpdateComputeConfig,
    ) -> Result<(), RegistryError> {
        let version = required_version_selector(&cmd.deployment_name, cmd.build_id.as_ref())?;
        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: version.deployment_name.clone(),
        };
        let changed = self
            .mutate_deployment(&key, |loaded, _now| {
                let Some(record) = loaded else {
                    return Err(RegistryError::NotFound);
                };
                let Some(version_record) = record.versions.get(&version.build_id) else {
                    return Err(RegistryError::NotFound);
                };
                // Idempotency dedupe is keyed per Version (its own request-id set), so a
                // replayed compute-config update is a no-op even after other Versions changed.
                if request_id_matches(&version_record.compute_config_request_ids, &cmd.request_id) {
                    return Ok(RegistryMutation::Unchanged(None));
                }
                validate_compute_config_change(&cmd.updates, &cmd.removals)?;

                let mut next = record.clone();
                {
                    let version_record = next
                        .versions
                        .get_mut(&version.build_id)
                        .expect("version present: resolved on the record this was cloned from");
                    apply_compute_config_change(
                        &mut version_record.compute_config,
                        &cmd.updates,
                        &cmd.removals,
                    )?;
                    validate_compute_config_shape(&version_record.compute_config)?;
                    let groups = cmd.updates.values().map(|update| &update.scaling_group);
                    self.check_metadata_is_text(record, groups.flat_map(compute_details))?;
                    if !cmd.request_id.is_empty() {
                        version_record
                            .compute_config_request_ids
                            .insert(cmd.request_id.clone());
                    }
                    version_record
                        .last_modifier_identity
                        .clone_from(&cmd.identity);
                }
                let removed = !version_record.compute_config.scaling_groups.is_empty()
                    && next.versions[&version.build_id]
                        .compute_config
                        .scaling_groups
                        .is_empty();
                Ok(RegistryMutation::Put(next, Some(removed)))
            })
            .await?
            .value;
        if let Some(removed) = changed {
            self.hint_compute_check(
                cmd.namespace_id,
                version.deployment_name,
                version.build_id,
                removed,
            )
            .await;
        }
        Ok(())
    }

    async fn hint_compute_check(
        &self,
        namespace_id: NamespaceId,
        deployment: DeploymentName,
        build: BuildId,
        removed: bool,
    ) {
        let key = ControllerInstanceKey {
            namespace_id,
            deployment_name: DeploymentId(deployment.0),
            build_id: RuntimeBuildId(build.0),
        };
        // The configuration already committed. If recording its removal fails,
        // the hint and catalog sweep can still observe the empty configuration.
        if removed
            && let Some(compute) = self.worker_compute.get()
            && let Err(error) = compute.observe_removal(&key).await
        {
            tracing::warn!(
                ?error,
                "could not record worker compute configuration removal"
            );
        }
        let _ = self
            .worker_compute_reconcile_sink
            .lock()
            .expect("worker-compute reconcile-sink lock poisoned")
            .try_reconcile(key);
    }

    /// A dry run checks the proposed shape. Explicit validation of the stored
    /// configuration also publishes its result when worker compute is enabled.
    pub async fn validate_compute_config(
        &self,
        cmd: ValidateComputeConfig,
    ) -> Result<(), RegistryError> {
        let version = required_version_selector(&cmd.deployment_name, cmd.build_id.as_ref())?;
        validate_compute_config_change(&cmd.updates, &cmd.removals)?;
        if cmd.updates.is_empty()
            && cmd.removals.is_empty()
            && let Some(compute) = self.worker_compute.get()
        {
            let namespace = WorkerComputeNamespace {
                namespace_id: cmd.namespace_id,
                name: cmd.namespace_name,
            };
            let key = ControllerInstanceKey {
                namespace_id: cmd.namespace_id,
                deployment_name: DeploymentId(version.deployment_name.0.clone()),
                build_id: RuntimeBuildId(version.build_id.0.clone()),
            };
            let deployment = DeploymentKey {
                namespace_id: cmd.namespace_id,
                deployment_name: version.deployment_name,
            };
            // As with registry updates, retry from a fresh snapshot after a
            // competing decision. An RPC must not report an unwritten check.
            for _ in 0..MAX_CAS_ATTEMPTS {
                let current = compute
                    .load_controller(&key)
                    .await
                    .map_err(RegistryError::from_storage_error)?;
                let record = self
                    .repository
                    .load_deployment(&deployment)
                    .await
                    .map_err(RegistryError::from_storage_error)?;
                let Some(stored) = record
                    .as_ref()
                    .and_then(|d| d.versions.get(&version.build_id))
                    .filter(|v| !v.compute_config.scaling_groups.is_empty())
                else {
                    // wci/client/client.go:340-357 @ v1.32.0
                    return Err(RegistryError::InvalidArgument("No prior compute config found, which means nothing can be removed and something needs to be added to be valid".into()));
                };
                if let Some(check) = compute
                    .check_provider(&namespace, &key, stored, current.as_ref(), self.now(), true)
                    .await
                    .map_err(RegistryError::from_storage_error)?
                {
                    // Record even a failing result before returning InvalidArgument
                    // (wci/workflow/workflow.go:313-328 and service/worker/workerdeployment/client.go:2156-2159 @ v1.32.0).
                    return if check.error_message.is_empty() {
                        Ok(())
                    } else {
                        Err(RegistryError::InvalidArgument(check.error_message))
                    };
                }
            }
            return Err(RegistryError::ResourceExhausted(
                "worker compute validation conflicted with concurrent writes".into(),
            ));
        }
        let mut proposed = ComputeConfig::default();
        apply_compute_config_change(&mut proposed, &cmd.updates, &cmd.removals)?;
        validate_compute_config_shape(&proposed)
    }

    pub async fn update_version_metadata(
        &self,
        cmd: UpdateMetadata,
    ) -> Result<VersionMetadataView, RegistryError> {
        validate_metadata_change(&cmd.upsert_entries, &cmd.remove_entries)?;
        let Some(version) =
            resolve_version_selector(&cmd.deployment_name, cmd.build_id.as_ref(), &cmd.version)?
        else {
            return Err(RegistryError::InvalidArgument(
                "deployment_version or version is required".to_string(),
            ));
        };
        let key = DeploymentKey {
            namespace_id: cmd.namespace_id,
            deployment_name: version.deployment_name.clone(),
        };
        let commit = self
            .mutate_deployment(&key, |loaded, _now| {
                let Some(record) = loaded else {
                    return Err(RegistryError::NotFound);
                };
                if !record.versions.contains_key(&version.build_id) {
                    return Err(RegistryError::NotFound);
                }
                self.check_metadata_is_text(record, cmd.upsert_entries.values())?;

                let mut next = record.clone();
                let view = {
                    let version_record = next
                        .versions
                        .get_mut(&version.build_id)
                        .expect("version present: resolved on the record this was cloned from");
                    for (key, value) in &cmd.upsert_entries {
                        version_record
                            .metadata
                            .entries
                            .insert(key.clone(), value.clone());
                    }
                    for key in &cmd.remove_entries {
                        version_record.metadata.entries.remove(key);
                    }
                    version_record
                        .last_modifier_identity
                        .clone_from(&cmd.identity);
                    VersionMetadataView {
                        deployment_name: version.deployment_name.clone(),
                        build_id: version.build_id.clone(),
                        metadata: version_record.metadata.clone(),
                        last_modifier_identity: version_record.last_modifier_identity.clone(),
                    }
                };
                Ok(RegistryMutation::Put(next, view))
            })
            .await?;
        Ok(commit.value)
    }

    async fn refresh_deployment_drainage_for_versions(
        &self,
        key: &DeploymentKey,
        build_ids: BTreeSet<BuildId>,
    ) -> Result<(), RegistryError> {
        if build_ids.is_empty() {
            return Ok(());
        }

        // Read open-pinned-workflow presence from the run repository *before* entering the
        // CAS closure: the closure must stay pure (no I/O), and this snapshot drives the
        // DRAINING-vs-DRAINED decision applied below.
        let mut open_pinned = BTreeMap::new();
        for build_id in &build_ids {
            let version = WorkerDeploymentVersionKey {
                deployment_name: key.deployment_name.clone(),
                build_id: build_id.clone(),
            };
            let has_open = match &self.run_repository {
                Some(repository) => repository
                    .has_open_pinned_workflows(key.namespace_id, &version)
                    .await
                    .map_err(RegistryError::from_storage_error)?,
                None => false,
            };
            open_pinned.insert(build_id.clone(), has_open);
        }

        self.mutate_deployment(key, |loaded, now| {
            let Some(record) = loaded else {
                return Ok(RegistryMutation::Unchanged(()));
            };
            let mut next = record.clone();
            let mut changed = false;
            for (build_id, has_open_pinned) in &open_pinned {
                let Some(version) = next.versions.get_mut(build_id) else {
                    continue;
                };
                // A version that became Current/Ramping again between the open-pinned read
                // and this commit is accepting new workflows, so any drainage info is
                // stale and must be cleared rather than recomputed (drainage_info is never
                // populated while current/ramping).
                if version_is_accepting_new_workflows(version) {
                    if version.drainage_info.take().is_some() {
                        changed = true;
                    }
                    continue;
                }
                if recompute_version_drainage(version, *has_open_pinned, now) {
                    changed = true;
                }
            }
            if changed {
                Ok(RegistryMutation::Put(next, ()))
            } else {
                Ok(RegistryMutation::Unchanged(()))
            }
        })
        .await
        .map(|_| ())
    }

    async fn refresh_due_deployment_drainage(
        &self,
        key: &DeploymentKey,
    ) -> Result<(), RegistryError> {
        let Some(record) = self
            .repository
            .load_deployment(key)
            .await
            .map_err(RegistryError::from_storage_error)?
        else {
            return Ok(());
        };
        let due = due_drainage_build_ids(
            &record,
            self.now(),
            drainage_visibility_grace_period(),
            drainage_refresh_interval(),
        );
        self.refresh_deployment_drainage_for_versions(key, due)
            .await
    }

    /// A historical queue missing from the target blocks routing only while
    /// it still carries work for the current version. An idle queue or one
    /// that has moved to a different deployment can safely be omitted
    /// (`service/worker/workerdeployment/client.go:1889-1922,1950-1954,1983-1992 @ v1.32.0`).
    async fn validate_missing_task_queues(
        &self,
        deployment: &StoredWorkerDeployment,
        target: &WorkerDeploymentVersionKey,
        change: RoutingChange<'_>,
        now: OffsetDateTime,
    ) -> Result<(), RegistryError> {
        // Percentage changes retain the same queues.
        // service/worker/workerdeployment/workflow.go:1031-1038 @ v1.32.0
        if matches!(change, RoutingChange::Ramping(..))
            && deployment.routing_config.ramping_version.as_ref() == Some(target)
        {
            return Ok(());
        }
        let Some(comparison_version) = deployment.routing_config.current_version.as_ref() else {
            return Ok(());
        };
        let Some(comparison) = deployment.versions.get(&comparison_version.build_id) else {
            return Ok(());
        };
        let Some(candidate) = deployment.versions.get(&target.build_id) else {
            return Err(RegistryError::NotFound);
        };
        let missing: Vec<_> = comparison
            .polled_task_queues
            .difference(&candidate.polled_task_queues)
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(());
        }

        let namespace_deployments = self
            .repository
            .list_all_for_namespace(deployment.namespace_id)
            .await
            .map_err(RegistryError::from_storage_error)?;
        for task_queue in missing {
            // Assignment to another deployment's Current version means this queue is
            // intentionally moving, rather than being orphaned by the proposed change.
            let moved = namespace_deployments.iter().any(|other| {
                other.name != deployment.name
                    && other
                        .routing_config
                        .current_version
                        .as_ref()
                        .and_then(|current| other.versions.get(&current.build_id))
                        .is_some_and(|current| current.polled_task_queues.contains(&task_queue))
            });
            if moved {
                continue;
            }

            // Production always supplies the run repository. A registry constructed
            // without one (legacy isolated tests) cannot prove a queue idle, so retain
            // the conservative pre-existing behavior and treat it as pressured.
            let has_pressure = match &self.run_repository {
                Some(repository) => repository
                    .has_deployment_task_queue_pressure(
                        deployment.namespace_id,
                        comparison_version,
                        &task_queue,
                        now - TASK_ADD_RATE_WINDOW,
                    )
                    .await
                    .map_err(RegistryError::from_storage_error)?,
                None => true,
            };
            if has_pressure {
                let version =
                    format_external_version_string(&target.deployment_name, &target.build_id);
                let message = match change {
                    RoutingChange::Current(_) => format!(
                        "proposed current version '{version}' is missing active task queues from the current version; these would become unversioned if it is set as the current version"
                    ),
                    RoutingChange::Ramping(..) => format!(
                        "proposed ramping version '{version}' is missing active task queues from the current version; these would become unversioned if it is set as the ramping version"
                    ),
                };
                return Err(RegistryError::FailedPrecondition(message));
            }
        }

        Ok(())
    }

    /// Give a loaded record the queue routes that it lacks.
    ///
    /// Until the end of an upgrade no record has them, so the first write after it
    /// adds them to each deployment, and nothing is lost. Later on, a process that
    /// doesn't know them must have written the record, and a share that an earlier
    /// change had left behind may be gone with them. Both records look the same.
    /// Only a process that has listed the routes before can tell, so one that
    /// started or came to the namespace after a loss takes it for the first case.
    ///
    /// It asks before the write. A listing that begins right after the commit can
    /// end before the writer has its answer. It shows the routes of this very
    /// write, which would then look like a loss.
    fn seed_queue_routes(
        &self,
        key: &DeploymentKey,
        record: &mut StoredWorkerDeployment,
    ) -> Option<SeededRoutes> {
        let queue_count = seed_legacy_queue_routes(record)?;
        let lost = self
            .routing_cache
            .lock()
            .expect("routing cache lock poisoned")
            .namespaces
            .get(&key.namespace_id)
            .is_some_and(|entry| entry.routed.contains(&key.deployment_name));
        Some(SeededRoutes { queue_count, lost })
    }

    /// Say that a write has given a deployment the queue routes that its record
    /// lacked, and count it if they were lost.
    ///
    /// Call it only for the write that wins: a failed one stores nothing, and a
    /// racing writer would be counted twice. Names stay out of the metric's labels,
    /// because nothing bounds them.
    fn report_seeded_routes(&self, key: &DeploymentKey, seeded: Option<SeededRoutes>) {
        let Some(SeededRoutes { queue_count, lost }) = seeded else {
            return;
        };
        let (namespace, deployment) = (key.namespace_id, &key.deployment_name.0);
        if lost {
            metrics::counter!(crate::metrics::QUEUE_ROUTING_RESEEDS_TOTAL).increment(1);
            tracing::warn!(
                ?namespace,
                %deployment,
                queue_count,
                "Rebuilt queue routing from the deployment's own fields, because its record has \
                 lost it. A queue may have lost a retained ramp. Finish the rollout before \
                 changing routing."
            );
        } else {
            tracing::info!(
                ?namespace,
                %deployment,
                queue_count,
                "Added queue routing from the deployment's own fields, because its record had \
                 none. This is expected once for each deployment after an upgrade."
            );
        }
    }

    /// Which forms a write that replaces `loaded` may use.
    ///
    /// A queue's route and the public token are stored behind what 0.9.1 knows.
    /// A deployment that has one of them was written by a node that had seen the
    /// end of the upgrade. This process may not have seen it yet, and must not
    /// drop them: callers hold that token, and only the routes know a share that
    /// an earlier change left behind.
    fn write_forms(&self, loaded: Option<&StoredWorkerDeployment>) -> SharedForms {
        match loaded {
            Some(record)
                if !record.queue_routing.is_empty() || record.public_conflict_token.is_some() =>
            {
                SharedForms::Current
            }
            _ => self.shared_forms.get(),
        }
    }

    /// Refuse a call that brings payload metadata which isn't UTF-8 while a node
    /// of 0.9.1 may be left. Metadata values are text there, so it couldn't read
    /// the deployment, nor list the namespace that the deployment is in.
    ///
    /// Ask after every other check of the call. The answer can only change from
    /// a refusal to none, so it needn't be the one that the write goes by.
    fn check_metadata_is_text<'a>(
        &self,
        loaded: &StoredWorkerDeployment,
        payloads: impl IntoIterator<Item = &'a Payload>,
    ) -> Result<(), UpgradeNotFinished> {
        let is_text = |payload: &Payload| {
            let mut values = payload.metadata.values();
            values.all(|value| std::str::from_utf8(value).is_ok())
        };
        if self.write_forms(Some(loaded)) == SharedForms::Current
            || payloads.into_iter().all(is_text)
        {
            Ok(())
        } else {
            Err(UpgradeNotFinished)
        }
    }

    // Explicit creation and update-with-start both count deployments only
    // for a new name. Like the visibility count, this check can race with
    // starts under other names. A concurrent creator of the same name gets
    // the ordinary retry even if it filled the last slot.
    // service/worker/workerdeployment/client.go:376-382,1184-1202,1521-1535,1566-1584 @ v1.32.0
    async fn put_deployment(
        &self,
        mut record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
        forms: SharedForms,
    ) -> Result<DeploymentCasResult, RegistryError> {
        if forms == SharedForms::Previous {
            // 0.9.1 ignores these two, and its next write drops them. An answer
            // that depends on them would change at a moment that nobody chose.
            // Without them, both releases answer from the same fields: the
            // routing configuration, the versions' queues and the generation.
            // This is the one place that every write goes through.
            record.queue_routing.clear();
            record.public_conflict_token = None;
        }
        if expected.is_none() {
            let limit = max_deployments_per_namespace();
            let count = self
                .repository
                .count_deployments(record.namespace_id, limit)
                .await
                .map_err(RegistryError::from_storage_error)?;
            if count >= limit {
                // A competing start can sort beyond the counted keys when
                // several names fill the last slot. Check this name exactly
                // so the retry can apply the winner's idempotency rules.
                let key = DeploymentKey {
                    namespace_id: record.namespace_id,
                    deployment_name: record.name,
                };
                if self
                    .repository
                    .load_deployment(&key)
                    .await
                    .map_err(RegistryError::from_storage_error)?
                    .is_some()
                {
                    return Ok(DeploymentCasResult::AlreadyExists);
                }
                return Err(RegistryError::DeploymentLimitReached(limit));
            }
        }
        self.repository
            .put_deployment(record, expected)
            .await
            .map_err(RegistryError::from_storage_error)
    }

    /// Core load → validate → CAS-commit loop for a single registry mutation.
    ///
    /// `validate` is a pure closure run against the freshly loaded snapshot (and the
    /// current time): it returns either [`RegistryMutation::Unchanged`] (no write,
    /// e.g. an idempotent replay or a missing-target no-op) or
    /// [`RegistryMutation::Put`] with the next record. The commit is conditioned on the
    /// repository generation observed at load time, so two correctness guarantees fall out:
    ///
    /// - **No mutation on rejection.** If `validate` returns `Err`, the loop returns
    ///   immediately without ever calling `put_deployment`; a rejected request cannot
    ///   leave a partial write.
    /// - **No lost update.** If another writer advanced the generation between load and
    ///   commit, the CAS reports `Conflict`/`NotFound`/`AlreadyExists` and the loop
    ///   reloads and re-runs `validate` against the new snapshot, bounded by
    ///   `MAX_CAS_ATTEMPTS` (then `ResourceExhausted`).
    ///
    /// `expected == None` (no record loaded) instructs the storage layer to perform a
    /// create that fails if the record now exists.
    pub async fn mutate_deployment<T, F>(
        &self,
        key: &DeploymentKey,
        mut validate: F,
    ) -> Result<RegistryCommit<T>, RegistryError>
    where
        F: FnMut(
            Option<&StoredWorkerDeployment>,
            OffsetDateTime,
        ) -> Result<RegistryMutation<T>, RegistryError>,
    {
        for _ in 0..MAX_CAS_ATTEMPTS {
            let mut loaded = self
                .repository
                .load_deployment(key)
                .await
                .map_err(RegistryError::from_storage_error)?;
            let expected = loaded.as_ref().map(|record| record.conflict_token);
            let now = self.now();
            let forms = self.write_forms(loaded.as_ref());
            let mut seeded = None;
            // Neither is stored in the older form. The token of a write is then
            // its own generation, the only one that a reader can find.
            if forms == SharedForms::Current
                && let Some(record) = &mut loaded
            {
                // Freeze the observed public value before a version-only write can
                // advance the generation, including the first write to a legacy record.
                // A manager change clears it to use the winning write's generation.
                // service/worker/workerdeployment/workflow.go:666-693,718-741,1209-1217,1291-1299 @ v1.32.0
                record
                    .public_conflict_token
                    .get_or_insert(record.conflict_token);
                // Capture the old memberships before a registration or eviction
                // can change which targets a document without deliveries implies.
                seeded = self.seed_queue_routes(key, record);
            }
            match validate(loaded.as_ref(), now)? {
                RegistryMutation::Unchanged(value) => {
                    return Ok(RegistryCommit {
                        conflict_token: expected,
                        public_conflict_token: loaded
                            .as_ref()
                            .map(StoredWorkerDeployment::public_conflict_token),
                        value,
                    });
                }
                RegistryMutation::Put(record, value) => {
                    let public = record.public_conflict_token;
                    match self.put_deployment(record, expected, forms).await? {
                        DeploymentCasResult::Applied { token } => {
                            self.invalidate_routing(key.namespace_id);
                            self.report_seeded_routes(key, seeded);
                            return Ok(RegistryCommit {
                                conflict_token: Some(token),
                                public_conflict_token: public.or(Some(token)),
                                value,
                            });
                        }
                        // Lost the CAS race: reload and re-validate against the snapshot
                        // the winning writer left behind.
                        DeploymentCasResult::Conflict
                        | DeploymentCasResult::NotFound
                        | DeploymentCasResult::AlreadyExists => continue,
                    }
                }
            }
        }

        Err(RegistryError::ResourceExhausted(
            "worker deployment registry resource exhausted".to_string(),
        ))
    }

    /// Return both sides of the routing decision from the same CAS attempt.
    /// A subsequent Describe could return another writer's token or commit a
    /// drainage refresh even on an exact repeat. Demoted versions stay Draining
    /// until the delayed drainage check.
    ///
    /// Exact repeats succeed with the observed token before the stale-token check.
    /// In asynchronous mode a different modifier still needs authorization and
    /// a fresh token, but a new routing revision would notify pins a second time.
    /// service/worker/workerdeployment/workflow.go:795-804,895-897,964-965,
    /// 1303-1310,1410-1412,1531-1532 and
    /// service/worker/workerdeployment/client.go:905-913,1022-1033 @ v1.32.0
    async fn mutate_routing(
        &self,
        key: &DeploymentKey,
        identity: &str,
        supplied_token: Option<ConflictToken>,
        allow_no_pollers: bool,
        ignore_missing_task_queues: bool,
        change: RoutingChange<'_>,
        apply: impl Fn(&mut StoredWorkerDeployment, OffsetDateTime),
    ) -> Result<(DeploymentView, StoredRoutingConfig), RegistryError> {
        let mut pollers = self.version_pollers();
        for _ in 0..MAX_CAS_ATTEMPTS {
            let loaded = self
                .repository
                .load_deployment(key)
                .await
                .map_err(RegistryError::from_storage_error)?;
            let now = self.now();
            let forms = self.write_forms(loaded.as_ref());
            let mut next = match loaded {
                Some(record) => record,
                None if allow_no_pollers => {
                    // Update-with-start establishes the initial token before
                    // validation. Even a rejected update leaves the deployment,
                    // and a repeat must return the token of the winning create.
                    // service/history/api/multioperation/api.go:344-376 and
                    // service/worker/workerdeployment/workflow.go:281-295 @ v1.32.0
                    let mut record =
                        auto_created_deployment(key.namespace_id, &key.deployment_name, now);
                    let result = self.put_deployment(record.clone(), None, forms).await?;
                    let DeploymentCasResult::Applied { token } = result else {
                        continue;
                    };
                    self.invalidate_routing(key.namespace_id);
                    record.conflict_token = token;
                    record
                }
                None => {
                    return Err(RegistryError::NotFoundMessage(format!(
                        "no Worker Deployment found with name '{}'; \
                     does your Worker Deployment have pollers?",
                        key.deployment_name.0
                    )));
                }
            };
            let expected = next.conflict_token;
            let previous = next.routing_config.clone();
            let changed = change.changes_route(&previous);
            if !changed && next.last_modifier_identity == identity {
                return Ok((deployment_view(&next), previous));
            }
            validate_supplied_conflict_token(supplied_token, next.public_conflict_token())?;
            // A caller who is not the manager still sees an invalid target.
            // Authorization precedes any version creation, eviction or queue check.
            // service/worker/workerdeployment/workflow.go:796-823,869-875,1305-1319,1371-1376
            // and service/worker/workerdeployment/client.go:406-410,905-915,1022-1035 @ v1.32.0
            let target = change.target(&previous)?;
            let missing = target.filter(|v| !next.versions.contains_key(&v.build_id));
            if let Some(version) = missing
                && !allow_no_pollers
            {
                return Err(RegistryError::NotFoundMessage(format!(
                    "build ID '{}' not found in Worker Deployment '{}'",
                    version.build_id.0, version.deployment_name.0
                )));
            }
            validate_manager_identity(&next, identity)?;
            // The older form has no routes to rebuild, so nothing is reported.
            let seeded = match forms {
                SharedForms::Current => self.seed_queue_routes(key, &mut next),
                SharedForms::Previous => None,
            };
            if let Some(version) = missing {
                let created = create_routing_version(&mut next, version, now, &mut pollers);
                if created.is_err() && pollers.ask(key).await {
                    continue;
                }
                created?;
            }
            // Version start precedes queue validation. On failure, commit only
            // the start (including any eviction) and return the error only if
            // this snapshot wins. A racing poll can satisfy the guard on retry.
            // service/worker/workerdeployment/workflow.go:678-693,869-888,946-965,
            // 1031-1049,1371-1406,1531-1532 @ v1.32.0
            let checked = if changed
                && !ignore_missing_task_queues
                && let Some(target) = target
            {
                self.validate_missing_task_queues(&next, target, change, now)
                    .await
            } else {
                Ok(())
            };
            let result = match checked {
                Err(error) if missing.is_none() => return Err(error),
                Err(error) => {
                    // Only the new version survives a failed routing check.
                    next.public_conflict_token.get_or_insert(expected);
                    Err(error)
                }
                Ok(()) => {
                    // The older form can't hold what this change leaves behind.
                    // Every other refusal comes first, and this one writes
                    // nothing, not even a version that the call would create.
                    if forms == SharedForms::Previous && leaves_a_share_behind(&next, change) {
                        return Err(UpgradeNotFinished.into());
                    }
                    // The winning generation becomes public even if only the
                    // modifier changed. No generation is predicted before CAS.
                    next.public_conflict_token = None;
                    identity.clone_into(&mut next.last_modifier_identity);
                    if changed {
                        apply(&mut next, now);
                        refresh_version_routing_state(&mut next, &previous);
                        deliver_routing_change(&mut next, &previous);
                    }
                    Ok(deployment_view(&next))
                }
            };
            match self.put_deployment(next, Some(expected), forms).await? {
                DeploymentCasResult::Applied { token } => {
                    self.invalidate_routing(key.namespace_id);
                    self.report_seeded_routes(key, seeded);
                    let mut view = result?;
                    view.conflict_token = token;
                    return Ok((view, previous));
                }
                // A competing writer can turn a change into a repeat. Recheck
                // the route, token, authorization and queue guards together.
                DeploymentCasResult::Conflict
                | DeploymentCasResult::NotFound
                | DeploymentCasResult::AlreadyExists => continue,
            }
        }

        Err(RegistryError::ResourceExhausted(
            "worker deployment registry resource exhausted".to_string(),
        ))
    }
}

impl fmt::Debug for DeploymentRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeploymentRegistry")
            .field("repository", &"<worker-deployment-repository>")
            .field("worker_registry", &"<worker-registry>")
            .field("clock", &"<registry-clock>")
            .finish()
    }
}

/// Result of a successful registry CAS helper call.
#[derive(Clone, Debug, PartialEq)]
pub struct RegistryCommit<T> {
    /// Generation covering this observation, including version-only writes.
    pub conflict_token: Option<ConflictToken>,
    /// Token to return to callers, absent only for a missing deployment.
    pub public_conflict_token: Option<ConflictToken>,
    /// Result of the validation that won the race.
    pub value: T,
}

/// Pure validation output consumed by the registry CAS helper.
///
/// `Unchanged` leaves both tokens intact. For an existing deployment,
/// `Put` preserves the public token carried by the loaded record unless
/// the caller clears it to publish the new generation.
#[derive(Clone, Debug, PartialEq)]
pub enum RegistryMutation<T> {
    Unchanged(T),
    Put(StoredWorkerDeployment, T),
}

/// Create a Worker Deployment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateDeployment {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub request_id: String,
    pub identity: String,
}

impl CreateDeployment {
    fn key(&self) -> DeploymentKey {
        DeploymentKey {
            namespace_id: self.namespace_id,
            deployment_name: self.deployment_name.clone(),
        }
    }
}

/// Lazily register the deployment/version implied by a versioned worker poll.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterPolledDeployment {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: BuildId,
    pub task_queue: String,
    pub task_queue_type: DeploymentTaskQueueType,
    pub identity: String,
}

impl RegisterPolledDeployment {
    fn key(&self) -> DeploymentKey {
        DeploymentKey {
            namespace_id: self.namespace_id,
            deployment_name: self.deployment_name.clone(),
        }
    }
}

/// Worker Deployment versioning view for a single task queue, surfaced by
/// `DescribeTaskQueue.versioning_info`.
///
/// `current_version`/`ramping_version` are `None` when the task queue routes to
/// unversioned workers (no current/ramping version includes it); the edge renders
/// the deprecated string form of a nil current as `__unversioned__` and a nil
/// ramping as empty, matching `task_queue_partition_manager.go:1264 @ v1.32.0`.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueVersioningView {
    /// Current version routing this task queue, or `None` for unversioned.
    pub current_version: Option<WorkerDeploymentVersionKey>,
    /// Ramping version routing a portion of this task queue, or `None`.
    pub ramping_version: Option<WorkerDeploymentVersionKey>,
    /// Whether the ramp on this task queue targets unversioned workers (nil
    /// ramping version at a non-zero percentage). Renders the deprecated ramping
    /// string as `__unversioned__` rather than empty.
    pub ramping_to_unversioned: bool,
    /// Percentage of traffic shifted to `ramping_version` (0.0 when not ramping).
    pub ramping_percentage: f32,
    /// Most recent current/ramping routing change time for this task queue.
    pub update_time: Option<OffsetDateTime>,
}

/// Delete a Worker Deployment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteDeployment {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub conflict_token: Option<ConflictToken>,
}

impl DeleteDeployment {
    fn key(&self) -> DeploymentKey {
        DeploymentKey {
            namespace_id: self.namespace_id,
            deployment_name: self.deployment_name.clone(),
        }
    }
}

/// List Worker Deployments in a namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListDeployments {
    pub namespace_id: NamespaceId,
    pub page_size: i32,
    pub next_page_token: String,
}

/// Create one Worker Deployment Version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateVersion {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: BuildId,
    pub compute_config: ComputeConfig,
    pub request_id: String,
    pub identity: String,
}

impl CreateVersion {
    fn key(&self) -> DeploymentKey {
        DeploymentKey {
            namespace_id: self.namespace_id,
            deployment_name: self.deployment_name.clone(),
        }
    }
}

/// Delete one Worker Deployment Version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteVersion {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub version: String,
    pub skip_drainage: bool,
    pub conflict_token: Option<ConflictToken>,
    pub identity: String,
}

/// Describe one Worker Deployment Version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribeVersion {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub version: String,
    pub report_task_queue_stats: bool,
}

/// Set the current Worker Deployment Version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetCurrent {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub conflict_token: Option<ConflictToken>,
    pub identity: String,
    pub allow_no_pollers: bool,
    pub ignore_missing_task_queues: bool,
}

/// Set the ramping Worker Deployment Version.
#[derive(Clone, Debug, PartialEq)]
pub struct SetRamping {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub ramping_percentage: f32,
    pub conflict_token: Option<ConflictToken>,
    pub identity: String,
    pub allow_no_pollers: bool,
    pub ignore_missing_task_queues: bool,
}

/// Set or clear the Worker Deployment manager identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetManager {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub new_manager_identity: Option<NewManagerIdentity>,
    pub conflict_token: Option<ConflictToken>,
    pub identity: String,
}

/// New manager identity oneof equivalent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NewManagerIdentity {
    ManagerIdentity(String),
    SelfIdentity,
}

/// One named compute-config scaling-group update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputeConfigScalingGroupUpdate {
    pub scaling_group: ComputeConfigScalingGroup,
    pub update_mask: Vec<String>,
}

/// Update one Worker Deployment Version compute config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateComputeConfig {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub updates: BTreeMap<String, ComputeConfigScalingGroupUpdate>,
    pub removals: BTreeSet<String>,
    pub request_id: String,
    pub identity: String,
}

/// Validate a proposed Worker Deployment Version compute-config change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidateComputeConfig {
    /// Namespace snapshot for a first check that precedes controller admission.
    pub namespace_name: String,
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub updates: BTreeMap<String, ComputeConfigScalingGroupUpdate>,
    pub removals: BTreeSet<String>,
    pub identity: String,
}

/// Update one Worker Deployment Version metadata map.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateMetadata {
    pub namespace_id: NamespaceId,
    pub deployment_name: DeploymentName,
    pub build_id: Option<BuildId>,
    pub version: String,
    pub upsert_entries: BTreeMap<String, Payload>,
    pub remove_entries: BTreeSet<String>,
    pub identity: String,
}

/// Caller-visible Worker Deployment record.
#[derive(Clone, Debug, PartialEq)]
pub struct DeploymentView {
    pub namespace_id: NamespaceId,
    pub name: DeploymentName,
    pub create_time: OffsetDateTime,
    pub routing_config: StoredRoutingConfig,
    pub last_modifier_identity: String,
    pub manager_identity: Option<String>,
    pub routing_config_update_state: RoutingConfigUpdateState,
    pub versions: Vec<VersionView>,
    pub conflict_token: ConflictToken,
}

/// Caller-visible Worker Deployment Version record.
#[derive(Clone, Debug, PartialEq)]
pub struct VersionView {
    /// Populated for deployment summaries even after configuration removal.
    pub provider_check: Option<WorkerComputeProviderCheck>,
    pub deployment_name: DeploymentName,
    pub build_id: BuildId,
    pub record: StoredVersion,
    pub task_queues: Vec<VersionTaskQueueView>,
}

/// Caller-visible task-queue view for a Worker Deployment Version.
#[derive(Clone, Debug, PartialEq)]
pub struct VersionTaskQueueView {
    pub task_queue: VersionTaskQueue,
    pub poller_count: Option<usize>,
    /// Live matching backlog, present only when the Describe request asked for
    /// task-queue stats.
    pub stats: Option<crate::broker::BrokerBacklogStats>,
    /// The same backlog snapshot grouped by effective priority band.
    pub stats_by_priority_key: Option<crate::PriorityBacklogStats>,
}

/// Page of Worker Deployment summaries.
#[derive(Clone, Debug, PartialEq)]
pub struct DeploymentPage {
    pub deployments: Vec<DeploymentView>,
    pub next_page_token: String,
}

/// Result of setting the current Worker Deployment Version.
#[derive(Clone, Debug, PartialEq)]
pub struct SetCurrentOutcome {
    pub conflict_token: ConflictToken,
    pub deployment: DeploymentView,
    pub previous_current_version: Option<BuildId>,
    pub previous_ramping_version: Option<BuildId>,
}

/// Result of setting the ramping Worker Deployment Version.
#[derive(Clone, Debug, PartialEq)]
pub struct SetRampingOutcome {
    pub conflict_token: ConflictToken,
    pub deployment: DeploymentView,
    pub previous_ramping_version: Option<BuildId>,
    pub previous_ramping_percentage: f32,
}

/// Result of setting or clearing the Worker Deployment manager identity.
#[derive(Clone, Debug, PartialEq)]
pub struct SetManagerOutcome {
    pub conflict_token: ConflictToken,
    pub deployment: DeploymentView,
    pub previous_manager_identity: Option<String>,
}

/// Caller-visible Worker Deployment Version metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionMetadataView {
    pub deployment_name: DeploymentName,
    pub build_id: BuildId,
    pub metadata: VersionMetadata,
    pub last_modifier_identity: String,
}

/// Runtime registry errors mapped by the edge to public RPC statuses.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RegistryError {
    /// No complete routing listing is available. Retry without changing the request.
    #[error("task queue routing unavailable")]
    RoutingUnavailable,
    /// The matching call expired before this partition could serve routing.
    #[error("context deadline exceeded")]
    RoutingTimedOut,
    #[error("worker deployment already exists")]
    AlreadyExists,
    #[error("worker deployment already exists (auto-created from worker polls)")]
    AlreadyExistsAutoCreated,
    #[error("worker deployment not found")]
    NotFound,
    /// Identify the missing deployment or build in the public error.
    #[error("{0}")]
    NotFoundMessage(String),
    #[error("worker deployment precondition failed: {0}")]
    FailedPrecondition(String),
    /// The home of one of the version's task queues didn't say whether workers
    /// still poll it. Nothing changed, and the same request can be tried again.
    /// Temporal also fails a delete whose describe call failed
    /// (service/worker/workerdeployment/version_workflow.go:665-692 @ v1.32.0).
    #[error(
        "cannot tell whether version '{0}' has active pollers, because the node that serves one of its task queues did not answer; try again"
    )]
    PollersUnknown(String),
    /// Carry the limit observed at refusal so a conformance override change
    /// cannot alter the error in transit.
    #[error("reached maximum deployments in namespace ({0})")]
    DeploymentLimitReached(usize),
    /// Version and task queue limits carry the workflow's message and the
    /// same namespace-scoped cause as deployment admission. Exhausted CAS
    /// retries must never be reported as a deployment limit.
    /// service/worker/workerdeployment/client.go:383-404,1365-1367 @ v1.32.0
    #[error("{0}")]
    RegistrationLimitReached(String),
    /// Matching conceals failures from the worker deployment client other than limits.
    /// service/matching/physical_task_queue_manager.go:119,823-838 @ v1.32.0
    #[error(
        "task queue is not ready to process polls from this deployment version, try again shortly"
    )]
    DeploymentVersionNotReady,
    /// Shutdown cancels waiters and held polls without another registration attempt.
    #[error("context canceled")]
    RegistrationCancelled,
    /// This node has closed its store, because it stops or lost its claim. The
    /// same request can be tried again on another node.
    #[error(transparent)]
    StorageClosed(StorageClosed),
    /// A later release wrote this record, and a node of that release can read it. The
    /// text doesn't name the record.
    #[error(transparent)]
    UnknownForm(UnknownStoredForm),
    /// The store refused every try because of other changes. Nothing was written.
    #[error(transparent)]
    Conflicts(ConflictsExhausted),
    /// An update failure whose message must be masked at the frontend.
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    ResourceExhausted(String),
    /// The database didn't answer. That says nothing about the deployment, and the
    /// same call can succeed later. A write may or may not have been applied.
    #[error("{0}")]
    StoreUnavailable(String),
    /// This node had no database connection to spare. The store call that needed one
    /// neither read nor wrote. Earlier store calls of the same operation may have.
    #[error(transparent)]
    StoreAtCapacity(#[from] PersistenceCapacityExhausted),
    #[error("invalid worker deployment argument: {0}")]
    InvalidArgument(String),
    /// A node of the release before may be left, and it couldn't read what the
    /// call stores. Nothing was written, and the same call succeeds once the
    /// upgrade is finished.
    #[error(transparent)]
    UpgradeNotFinished(#[from] UpgradeNotFinished),
}

impl RegistryError {
    /// Tell a store that a later call can reach from one that no repetition helps.
    ///
    /// The second is a fault of the server, such as a record that can't be read. It must
    /// never look like a refusal of the request.
    fn from_storage_error(error: anyhow::Error) -> Self {
        // A provider check that couldn't look up its endpoint holds the store's error inside.
        let lookup = error.downcast_ref::<crate::nexus::NexusEndpointLookupError>();
        let error = lookup.map_or(&error, |lookup| lookup.cause());
        if let Some(closed) = error.downcast_ref::<StorageClosed>() {
            return Self::StorageClosed(*closed);
        }
        if error.is::<PersistenceCapacityExhausted>() {
            return PersistenceCapacityExhausted.into();
        }
        if let Some(form) = UnknownStoredForm::in_chain(error) {
            return Self::UnknownForm(form.clone());
        }
        if ConflictsExhausted::in_chain(error) {
            return Self::Conflicts(ConflictsExhausted {
                write: "worker deployment registry",
            });
        }
        // The text says what to change, so the caller must be able to read it.
        if let Some(refusal) = error.downcast_ref::<DeploymentTooLarge>() {
            return Self::FailedPrecondition(refusal.to_string());
        }
        if is_store_outage(error) {
            // A client reads this text.
            Self::StoreUnavailable(format!("registry storage operation failed: {error}"))
        } else {
            // This one is for the log, and only the cause says what is wrong with a
            // damaged record. The context above it says which record it is.
            Self::Internal(format!("registry storage operation failed: {error:#}"))
        }
    }
}

pub fn deployment_view(record: &StoredWorkerDeployment) -> DeploymentView {
    DeploymentView {
        namespace_id: record.namespace_id,
        name: record.name.clone(),
        create_time: record.create_time,
        routing_config: record.routing_config.clone(),
        last_modifier_identity: record.last_modifier_identity.clone(),
        manager_identity: record.manager_identity.clone(),
        routing_config_update_state: record.routing_config_update_state,
        versions: record
            .versions
            .values()
            .map(|version| {
                let mut summary = version_view(&record.name, version);
                // A routing-created version has no explicit create request.
                // Before activation or a poll its deployment summary starts
                // inactive, while DescribeVersion sees the created version.
                // service/frontend/workflow_handler.go:198-210,
                // service/worker/workerdeployment/workflow.go:650-657,687-691,
                // service/worker/workerdeployment/client.go:1431,1720-1724,1831-1845 @ v1.32.0
                if version.status == WorkerDeploymentVersionStatus::Created
                    && version.create_request_ids.is_empty()
                {
                    summary.record.status = WorkerDeploymentVersionStatus::Inactive;
                }
                summary
            })
            .collect(),
        conflict_token: record.public_conflict_token(),
    }
}

pub fn version_view(deployment_name: &DeploymentName, record: &StoredVersion) -> VersionView {
    version_view_with_stats(deployment_name, record, false)
}

pub fn version_view_with_stats(
    deployment_name: &DeploymentName,
    record: &StoredVersion,
    report_task_queue_stats: bool,
) -> VersionView {
    VersionView {
        provider_check: None,
        deployment_name: deployment_name.clone(),
        build_id: record.build_id.clone(),
        record: record.clone(),
        task_queues: record
            .polled_task_queues
            .iter()
            .cloned()
            .map(|task_queue| VersionTaskQueueView {
                task_queue,
                poller_count: report_task_queue_stats.then_some(0),
                stats: report_task_queue_stats.then_some(Default::default()),
                stats_by_priority_key: report_task_queue_stats.then_some(Default::default()),
            })
            .collect(),
    }
}

pub fn format_legacy_version_string(
    deployment_name: &DeploymentName,
    build_id: &BuildId,
) -> String {
    format!("{}.{}", deployment_name.0, build_id.0)
}

/// Format the structured v0.32 deployment-version identity used by current APIs.
///
/// v1.32.0 retains the dot-separated deprecated string field, but public errors
/// from the v0.32 version-management RPCs render `<deployment>:<build>` via
/// `WorkerDeploymentVersionToStringV32` (`service/worker/workerdeployment/util.go
/// @ v1.32.0`). Keeping the formatter separate prevents legacy wire fields from
/// silently changing representation.
pub fn format_external_version_string(
    deployment_name: &DeploymentName,
    build_id: &BuildId,
) -> String {
    format!("{}:{}", deployment_name.0, build_id.0)
}

pub fn resolve_version_selector(
    deployment_name: &DeploymentName,
    build_id: Option<&BuildId>,
    version: &str,
) -> Result<Option<WorkerDeploymentVersionKey>, RegistryError> {
    if let Some(build_id) = build_id {
        if deployment_name.0.is_empty() || build_id.0.is_empty() {
            return Err(RegistryError::InvalidArgument(
                "deployment_name and build_id are required".to_string(),
            ));
        }
        return Ok(Some(WorkerDeploymentVersionKey {
            deployment_name: deployment_name.clone(),
            build_id: build_id.clone(),
        }));
    }

    parse_legacy_version_string(version)
}

pub fn parse_legacy_version_string(
    version: &str,
) -> Result<Option<WorkerDeploymentVersionKey>, RegistryError> {
    // Empty and the `__unversioned__` sentinel both mean "unversioned" (nil Version),
    // not a parse error.
    if version.is_empty() || version == UNVERSIONED_VERSION_SENTINEL {
        return Ok(None);
    }

    // v1.32.0 accepts both `<deployment>.<build_id>` and `<deployment>:<build_id>`;
    // a string with neither delimiter is malformed
    // (`common/worker_versioning/worker_versioning.go:1231 @ v1.32.0`).
    let Some((deployment, build_id)) = version.split_once('.').or_else(|| version.split_once(':'))
    else {
        return Err(RegistryError::InvalidArgument(format!(
            "malformed worker deployment version {version:?}"
        )));
    };

    if deployment.is_empty() || build_id.is_empty() {
        return Err(RegistryError::InvalidArgument(
            "deployment_name and build_id are required".to_string(),
        ));
    }

    Ok(Some(WorkerDeploymentVersionKey {
        deployment_name: DeploymentName(deployment.to_string()),
        build_id: BuildId(build_id.to_string()),
    }))
}

fn routing_version_key(
    deployment_name: &DeploymentName,
    build_id: Option<&BuildId>,
) -> Result<Option<WorkerDeploymentVersionKey>, RegistryError> {
    let Some(build_id) = build_id else {
        return Ok(None);
    };
    if build_id.0.is_empty() {
        return Ok(None);
    }
    if deployment_name.0.is_empty() {
        return Err(RegistryError::InvalidArgument(
            "deployment_name is required".to_string(),
        ));
    }
    Ok(Some(WorkerDeploymentVersionKey {
        deployment_name: deployment_name.clone(),
        build_id: build_id.clone(),
    }))
}

fn task_queue_family_count(version: &StoredVersion) -> usize {
    version
        .polled_task_queues
        .iter()
        .map(|task_queue| task_queue.name.as_str())
        .collect::<BTreeSet<_>>()
        .len()
}

fn version_limit_message(
    deployment_name: &DeploymentName,
    build_id: &BuildId,
    max_versions: usize,
) -> String {
    // Registration uses the dot-separated version even for structured polls.
    // service/worker/workerdeployment/workflow.go:680-684,718-726 @ v1.32.0
    format!(
        "cannot add version {} since maximum number of versions ({max_versions}) have been registered in the deployment",
        format_legacy_version_string(deployment_name, build_id)
    )
}

fn membership_result(
    present: bool,
    deployment_name: &str,
    build_id: &str,
    task_queue: &str,
) -> Result<(), RegistryError> {
    if present {
        return Ok(());
    }
    Err(RegistryError::FailedPrecondition(format!(
        "Pinned version '{deployment_name}:{build_id}' is not present in task queue '{task_queue}' of type 'Workflow'"
    )))
}

fn task_queue_limit_error(task_queue: &str, max_task_queues: usize) -> RegistryError {
    // The deployment workflow adds the queue name to the version's refusal.
    // service/worker/workerdeployment/workflow.go:742-750 @ v1.32.0
    RegistryError::RegistrationLimitReached(format!(
        "cannot add task queue {task_queue} since maximum number of task queues ({max_task_queues}) have been registered in deployment"
    ))
}

/// Remove the oldest Version eligible for server-initiated maintenance.
///
/// Temporal tries Versions in ascending creation order when an add reaches the
/// configured cap. The internal deletion bypasses manager identity but retains
/// routing, active-poller, and drainage gates (`workflow.go:1574-1593 @ v1.32.0`).
/// Selection and removal happen inside the caller's CAS closure so a racing write
/// causes the entire delete-plus-insert decision to be re-evaluated.
///
/// Nothing is removed while an older version's pollers are still to be asked
/// about. The caller then asks and tries again. A version whose homes don't
/// answer is passed over, as one that Temporal fails to delete is
/// (service/worker/workerdeployment/workflow.go:1574-1590 @ v1.32.0).
fn try_delete_oldest_eligible_version(
    deployment: &mut StoredWorkerDeployment,
    pollers: &mut VersionPollers<'_>,
    now: OffsetDateTime,
) -> bool {
    let mut oldest_first: Vec<_> = deployment.versions.values().collect();
    oldest_first.sort_by_key(|version| (version.create_time, &version.build_id));
    let candidate = oldest_first
        .into_iter()
        .find(|record| {
            let version = WorkerDeploymentVersionKey {
                deployment_name: deployment.name.clone(),
                build_id: record.build_id.clone(),
            };
            validate_version_delete_preconditions(
                deployment, None, record, &version, false, pollers, now,
            )
            .is_ok()
        })
        .map(|record| record.build_id.clone());

    !pollers.must_ask() && candidate.is_some_and(|build_id| remove_version(deployment, &build_id))
}

// Drainage changes only status. Explicit deletion and eviction forget the
// build, dropping a queue's configuration only with its last membership.
// service/worker/workerdeployment/version_workflow.go:588-605,613-640,1200-1212
// and service/matching/matching_engine.go:3857-3894 @ v1.32.0
fn remove_version(deployment: &mut StoredWorkerDeployment, build: &BuildId) -> bool {
    let Some(removed) = deployment.versions.remove(build) else {
        return false;
    };
    for queue in removed.polled_task_queues {
        if !deployment
            .versions
            .values()
            .any(|v| v.polled_task_queues.contains(&queue))
        {
            deployment.queue_routing.remove(&queue);
        }
    }
    true
}

fn create_routing_version(
    deployment: &mut StoredWorkerDeployment,
    version: &WorkerDeploymentVersionKey,
    now: OffsetDateTime,
    pollers: &mut VersionPollers<'_>,
) -> Result<(), RegistryError> {
    let max_versions = max_versions_per_deployment();
    if deployment.versions.len() >= max_versions
        && !try_delete_oldest_eligible_version(deployment, pollers, now)
    {
        // Both routing updates handle the workflow failure as INTERNAL before
        // the client can classify it as a registration limit. The frontend
        // needs the original message to compute the public error hash.
        // service/worker/workerdeployment/workflow.go:874-876,1375-1377,
        // service/worker/workerdeployment/util.go:340-364 and
        // service/worker/workerdeployment/client.go:406-414,914-917,1034-1037 @ v1.32.0
        return Err(RegistryError::Internal(version_limit_message(
            &version.deployment_name,
            &version.build_id,
            max_versions,
        )));
    }

    deployment.versions.insert(
        version.build_id.clone(),
        StoredVersion {
            build_id: version.build_id.clone(),
            status: WorkerDeploymentVersionStatus::Created,
            create_time: now,
            routing_changed_time: None,
            current_since_time: None,
            ramping_since_time: None,
            first_activation_time: None,
            last_current_time: None,
            last_deactivation_time: None,
            ramp_percentage: 0.0,
            drainage_info: None,
            metadata: VersionMetadata::default(),
            compute_config: ComputeConfig::default(),
            // The routing operator modifies the deployment. The version
            // starts without a modifier (service/worker/workerdeployment/workflow.go:881-885,1381-1385
            // and service/worker/workerdeployment/activities.go:300 @ v1.32.0).
            last_modifier_identity: String::new(),
            polled_task_queues: BTreeSet::new(),
            create_request_ids: BTreeSet::new(),
            compute_config_request_ids: BTreeSet::new(),
        },
    );
    Ok(())
}

// A promotion changes both targets but only displaces the old current.
// A ramp update can reach current's queues without changing current itself.
// service/worker/workerdeployment/workflow.go:996-1005,1063-1095,1440-1459,1474-1483
// and service/worker/workerdeployment/version_workflow.go:1005-1029 @ v1.32.0
fn refresh_version_routing_state(
    deployment: &mut StoredWorkerDeployment,
    previous: &StoredRoutingConfig,
) {
    let route = &deployment.routing_config;
    let displaced = if route.current_version != previous.current_version {
        if let Some(target) = &route.current_version
            && let Some(version) = deployment.versions.get_mut(&target.build_id)
        {
            mark_version_current(
                version,
                route
                    .current_version_changed_time
                    .expect("promotion sets the current change time"),
            );
        }
        previous.current_version.as_ref()
    } else {
        if let Some(target) = &route.ramping_version
            && let Some(version) = deployment.versions.get_mut(&target.build_id)
        {
            mark_version_ramping(version, route);
        }
        previous
            .ramping_version
            .as_ref()
            .filter(|old| Some(*old) != route.ramping_version.as_ref())
    };

    if let Some(target) = displaced
        && let Some(version) = deployment.versions.get_mut(&target.build_id)
    {
        let last_change = route
            .current_version_changed_time
            .max(route.ramping_version_changed_time)
            .max(route.ramping_version_percentage_changed_time)
            .expect("a routing change sets at least one change time");
        mark_version_draining(version, last_change);
    }
}

fn mark_version_current(version: &mut StoredVersion, now: OffsetDateTime) {
    version.status = WorkerDeploymentVersionStatus::Current;
    version.routing_changed_time = Some(now);
    version.current_since_time = Some(now);
    version.ramping_since_time = None;
    // first_activation_time records the *first* time this version ever became active, so
    // it is only seeded once and preserved across later re-activations.
    version.first_activation_time.get_or_insert(now);
    version.last_current_time = Some(now);
    version.last_deactivation_time = None;
    version.ramp_percentage = 0.0;
    // Becoming Current means accepting new workflows again; any prior drainage is void.
    version.drainage_info = None;
}

fn mark_version_ramping(version: &mut StoredVersion, route: &StoredRoutingConfig) {
    version.status = WorkerDeploymentVersionStatus::Ramping;
    version.routing_changed_time = route.ramping_version_percentage_changed_time;
    version.current_since_time = None;
    version.ramping_since_time = route.ramping_version_changed_time;
    version.first_activation_time = version.first_activation_time.or(version.ramping_since_time);
    version.last_deactivation_time = None;
    version.ramp_percentage = route.ramping_version_percentage;
    version.drainage_info = None;
}

fn mark_version_draining(version: &mut StoredVersion, now: OffsetDateTime) {
    version.status = WorkerDeploymentVersionStatus::Draining;
    version.routing_changed_time = Some(now);
    version.current_since_time = None;
    version.ramping_since_time = None;
    version.last_deactivation_time = Some(now);
    version.ramp_percentage = 0.0;
    // Only seed initial DRAINING state; never overwrite an existing DrainageInfo, whose
    // status/last_changed_time are owned by the open-pinned-workflow recompute path
    // (`recompute_version_drainage`).
    if version.drainage_info.is_none() {
        version.drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Draining,
            last_changed_time: now,
            last_checked_time: now,
        });
    }
}

fn version_is_accepting_new_workflows(version: &StoredVersion) -> bool {
    matches!(
        version.status,
        WorkerDeploymentVersionStatus::Current | WorkerDeploymentVersionStatus::Ramping
    )
}

fn due_drainage_build_ids(
    deployment: &StoredWorkerDeployment,
    now: OffsetDateTime,
    visibility_grace_period: Duration,
    refresh_interval: Duration,
) -> BTreeSet<BuildId> {
    deployment
        .versions
        .iter()
        .filter_map(|(build_id, version)| {
            let info = version.drainage_info.as_ref()?;
            if version.status != WorkerDeploymentVersionStatus::Draining
                || info.status != VersionDrainageStatus::Draining
            {
                return None;
            }
            // v1.32.0 distinguishes the first check by equal changed/checked
            // timestamps: visibility gets one grace period to catch up; later checks
            // use the regular refresh interval (`version_workflow.go:1086-1118`).
            let interval = if info.last_checked_time == info.last_changed_time {
                visibility_grace_period
            } else {
                refresh_interval
            };
            (now - info.last_checked_time >= interval).then_some(build_id.clone())
        })
        .collect()
}

fn recompute_version_drainage(
    version: &mut StoredVersion,
    has_open_pinned_workflows: bool,
    now: OffsetDateTime,
) -> bool {
    // Another call can have stored its answer since this one read the runs. Only a version
    // that is still DRAINING takes this answer, so that a late one never turns DRAINED
    // back (`refreshDrainageInfo` in
    // service/worker/workerdeployment/version_workflow.go:1138-1141 @ v1.32.0).
    let Some(info) = version
        .drainage_info
        .as_mut()
        .filter(|info| info.status == VersionDrainageStatus::Draining)
    else {
        return false;
    };
    // A version is DRAINED once no open workflow is pinned to it. last_changed_time
    // advances only then; last_checked_time advances on every check, so callers can tell
    // a fresh one from a stale one.
    let mut changed = info.last_checked_time != now;
    info.last_checked_time = now;
    let version_status = if has_open_pinned_workflows {
        WorkerDeploymentVersionStatus::Draining
    } else {
        info.status = VersionDrainageStatus::Drained;
        info.last_changed_time = now;
        changed = true;
        WorkerDeploymentVersionStatus::Drained
    };
    if version.status != version_status {
        version.status = version_status;
        changed = true;
    }
    changed
}

/// Current and ramping versions reject deletion before the manager check.
/// Only automatic eviction omits the caller. An authorized caller can skip
/// drainage, but a recent poll still prevents deletion. That check comes last
/// because it is the only one that can need another node's answer.
/// service/worker/workerdeployment/workflow.go:1168-1206 and
/// service/worker/workerdeployment/version_workflow.go:555-567 @ v1.32.0
fn validate_version_delete_preconditions(
    deployment: &StoredWorkerDeployment,
    caller: Option<&str>,
    version_record: &StoredVersion,
    version: &WorkerDeploymentVersionKey,
    skip_drainage: bool,
    pollers: &mut VersionPollers<'_>,
    now: OffsetDateTime,
) -> Result<(), RegistryError> {
    if deployment.routing_config.current_version.as_ref() == Some(version)
        || deployment.routing_config.ramping_version.as_ref() == Some(version)
    {
        return Err(RegistryError::FailedPrecondition(format!(
            "version '{}' cannot be deleted since it is current or ramping",
            format_external_version_string(&version.deployment_name, &version.build_id)
        )));
    }

    if let Some(identity) = caller {
        validate_manager_identity(deployment, identity)?;
    }

    if !skip_drainage
        && version_record
            .drainage_info
            .as_ref()
            .is_some_and(|info| info.status != VersionDrainageStatus::Drained)
    {
        return Err(RegistryError::FailedPrecondition(format!(
            "version '{}' cannot be deleted since it is draining",
            format_external_version_string(&version.deployment_name, &version.build_id)
        )));
    }

    let name = || format_external_version_string(&version.deployment_name, &version.build_id);
    match pollers.recent(deployment, version_record, now) {
        Some(false) => Ok(()),
        Some(true) => Err(RegistryError::FailedPrecondition(format!(
            "version '{}' cannot be deleted since it has active pollers",
            name()
        ))),
        None => Err(RegistryError::PollersUnknown(name())),
    }
}

fn required_version_selector(
    deployment_name: &DeploymentName,
    build_id: Option<&BuildId>,
) -> Result<WorkerDeploymentVersionKey, RegistryError> {
    let Some(build_id) = build_id else {
        return Err(RegistryError::InvalidArgument(
            "deployment_version is required".to_string(),
        ));
    };
    if deployment_name.0.is_empty() {
        return Err(RegistryError::InvalidArgument(
            "deployment name cannot be empty".to_string(),
        ));
    }
    if build_id.0.is_empty() {
        return Err(RegistryError::InvalidArgument(
            "deployment build ID cannot be empty".to_string(),
        ));
    }
    Ok(WorkerDeploymentVersionKey {
        deployment_name: deployment_name.clone(),
        build_id: build_id.clone(),
    })
}

fn validate_compute_config_change(
    updates: &BTreeMap<String, ComputeConfigScalingGroupUpdate>,
    removals: &BTreeSet<String>,
) -> Result<(), RegistryError> {
    for name in updates.keys() {
        validate_non_empty_key(name, "compute config scaling group")?;
    }
    for name in removals {
        validate_non_empty_key(name, "compute config scaling group")?;
        if updates.contains_key(name) {
            return Err(RegistryError::InvalidArgument(format!(
                "compute config scaling group {name:?} cannot be both updated and removed"
            )));
        }
    }
    for update in updates.values() {
        for path in &update.update_mask {
            if !is_accepted_compute_config_mask_path(path) {
                return Err(RegistryError::InvalidArgument(format!(
                    "unsupported compute config update mask path {path:?}"
                )));
            }
        }
    }
    Ok(())
}

fn validate_compute_config_shape(compute_config: &ComputeConfig) -> Result<(), RegistryError> {
    // Remote-provider eligibility is pure and endpoint-agnostic: endpoint
    // existence is checked separately on reconciliation and delivery, so
    // Worker Deployment and Nexus endpoint resources can be authored in either
    // order. The mutation closure applies changes to a clone before this call,
    // preserving the existing CAS atomicity on rejection.
    crate::worker_compute::validate_compute_config(compute_config)
        .map(|_| ())
        .map_err(|error| RegistryError::InvalidArgument(error.to_string()))
}

fn delivered_route(config: &StoredRoutingConfig) -> StoredQueueRouting {
    StoredQueueRouting {
        revision_number: config.revision_number,
        current: config.current_version.as_ref().map(|v| v.build_id.clone()),
        current_changed_time: config.current_version_changed_time,
        ramping: config.ramping_version.as_ref().map(|v| v.build_id.clone()),
        ramp_percentage: config.ramping_version_percentage,
        ramp_percentage_changed_time: config.ramping_version_percentage_changed_time,
    }
}

// Registration and routing read the same CAS generation. If registration wins, the
// retried change sees its membership. If routing wins, registration delivers
// the winning config. There are no delayed writers, so the two senders of one
// change can only overwrite each other with identical data.
// service/matching/matching_engine.go:2314-2323 and
// service/worker/workerdeployment/version_workflow.go:1345-1369,1440-1466 @ v1.32.0
fn deliver_routing_change(deployment: &mut StoredWorkerDeployment, previous: &StoredRoutingConfig) {
    let next = &deployment.routing_config;
    let (old_sender, new_sender) = if previous.current_version != next.current_version {
        // Promotion clears the ramp in this same delivery to both currents.
        // service/worker/workerdeployment/workflow.go:1433-1508 @ v1.32.0
        (&previous.current_version, &next.current_version)
    } else {
        // Setting or clearing an unversioned ramp goes through current. Moving
        // it to a build goes only through that build. A displaced named ramp
        // always sends, even if the new ramp has no queues in common with it.
        // service/worker/workerdeployment/workflow.go:996-1005,1063-1098,1120-1126 @ v1.32.0
        let sender = if next.ramping_to_unversioned
            || (previous.ramping_to_unversioned && next.ramping_version.is_none())
        {
            &next.current_version
        } else {
            &next.ramping_version
        };
        (&previous.ramping_version, sender)
    };
    let route = delivered_route(next);
    for sender in [old_sender, new_sender].into_iter().flatten() {
        if let Some(version) = deployment.versions.get(&sender.build_id) {
            for queue in &version.polled_task_queues {
                deployment
                    .queue_routing
                    .insert(queue.clone(), route.clone());
            }
        }
    }
}

/// Whether `change` moves the ramp from unversioned workers to a build and leaves
/// their share behind on a queue: one that the current version serves and the
/// build doesn't.
///
/// Such a change goes out only through the build, so the older share stays on
/// that queue ([`deliver_routing_change`]). A deployment without deliveries has
/// one ramp for all its queues and can't say so. It would send the share to the
/// current version instead.
///
/// No other change does this. A ramp to unversioned workers starts, changes and
/// ends through the current version. A ramp to a build changes through that
/// build. A new current version goes out through itself and the one before. After
/// each of them the deployment's own fields name the same build for the queue.
/// Whether a run that has moved before goes there also depends on the revision
/// that comes with the answer ([`legacy_queue_route`]).
fn leaves_a_share_behind(deployment: &StoredWorkerDeployment, change: RoutingChange<'_>) -> bool {
    let RoutingChange::Ramping(target, _) = change else {
        return false;
    };
    let config = &deployment.routing_config;
    let queues = |version: &WorkerDeploymentVersionKey| {
        let version = deployment.versions.get(&version.build_id)?;
        Some(&version.polled_task_queues)
    };
    config.ramping_to_unversioned
        && target
            .and_then(queues)
            .zip(config.current_version.as_ref().and_then(queues))
            .is_some_and(|(by_target, by_current)| !by_current.is_subset(by_target))
}

fn serves_queue(
    deployment: &StoredWorkerDeployment,
    build: &BuildId,
    queue: &VersionTaskQueue,
) -> bool {
    deployment
        .versions
        .get(build)
        .is_some_and(|v| v.polled_task_queues.contains(queue))
}

/// What a deployment without deliveries says to `queue`, which one of its
/// versions serves: its own configuration, as if every change had reached every
/// queue. A write in the present form stores this answer before it changes the
/// fields that it comes from.
///
/// The answer carries the deployment's own revision, not the one of the version
/// that it names. A run stays on its build while the queue's revision is lower
/// than the run's, because the change that moved the run may still be on its way
/// to that queue (`auto_upgrade_target`). Here nothing is on its way. Neither
/// the end of a ramp nor its move to another build raises the current version's
/// revision, so with that one a run that the ramp had taken would stay on the
/// ramp's build, where no worker may be left.
///
/// Deliveries differ from this for one reason: a change doesn't reach a queue
/// that no version in it serves, so that queue keeps its lower revision. Here
/// every queue has the revision of the last change. Three things follow:
///
/// - An activity on such a queue stays on the build of a run that the change has
///   moved. Here it follows its queue.
/// - A pinned run on such a queue that has declined the current version isn't
///   told of it again. Here each later change of the deployment tells it once
///   more, and the first write in the present form stores that higher revision.
/// - An activity that a ramp takes can have a higher revision than its workflow's
///   queue, and then moves the workflow too
///   (service/history/api/recordactivitytaskstarted/api.go:231-234 @ v1.32.0).
///   Here both have the same one, so the workflow follows its own queue.
fn legacy_queue_route(
    deployment: &StoredWorkerDeployment,
    queue: &VersionTaskQueue,
) -> StoredQueueRouting {
    let config = &deployment.routing_config;
    let mut route = delivered_route(config);
    // An unversioned ramp goes out through the current version.
    let served_by_current = route
        .current
        .as_ref()
        .is_some_and(|build| serves_queue(deployment, build, queue));
    if config.ramping_to_unversioned && !served_by_current {
        route.ramp_percentage = 0.0;
        route.ramp_percentage_changed_time = None;
    }
    route
}

fn seed_legacy_queue_routes(deployment: &mut StoredWorkerDeployment) -> Option<usize> {
    if !deployment.queue_routing.is_empty() {
        return None;
    }
    for version in deployment.versions.values() {
        for queue in &version.polled_task_queues {
            if !deployment.queue_routing.contains_key(queue) {
                let route = legacy_queue_route(deployment, queue);
                deployment.queue_routing.insert(queue.clone(), route);
            }
        }
    }
    let count = deployment.queue_routing.len();
    (count > 0 && deployment.routing_config.revision_number > 0).then_some(count)
}

/// Select independently from the deliveries to this queue name and type.
/// Either a delivery or membership gives Describe a view. A member without
/// a delivery uses implicit unversioned routing with revision zero.
/// common/worker_versioning/worker_versioning.go:401-419,899-934,1013-1048 @ v1.32.0
pub(crate) fn queue_routing(
    deployments: &[StoredWorkerDeployment],
    queue: &VersionTaskQueue,
) -> Option<StoredRoutingConfig> {
    let mut answer = None;
    let mut current = None;
    let mut ramp = None;
    for deployment in deployments {
        let fallback;
        let route = if let Some(route) = deployment.queue_routing.get(queue) {
            route
        } else {
            if !deployment
                .versions
                .values()
                .any(|v| v.polled_task_queues.contains(queue))
            {
                continue;
            }
            // Only an entirely absent table calls for legacy reconstruction.
            // A missing entry in a partial table means no delivery yet.
            fallback = if deployment.queue_routing.is_empty() {
                legacy_queue_route(deployment, queue)
            } else {
                StoredQueueRouting::default()
            };
            &fallback
        };
        // Revisions belong to a deployment. A combined answer has no
        // aggregate revision, so dispatch must use the selected side's.
        let config = answer.get_or_insert_with(StoredRoutingConfig::default);
        let version = |build: &BuildId| WorkerDeploymentVersionKey {
            deployment_name: deployment.name.clone(),
            build_id: build.clone(),
        };
        // A named nonmember cannot stand in for an explicit unversioned
        // change. Named members outrank any unversioned change. Temporal
        // keeps the first equal time in map order. Use ascending names so
        // different readers agree even if the listing order differs.
        // common/worker_versioning/worker_versioning.go:1013-1048 @ v1.32.0
        let rank = |build: Option<&BuildId>, changed: Option<OffsetDateTime>| {
            let time = changed?;
            build
                .is_none_or(|id| serves_queue(deployment, id, queue))
                .then_some((build.is_some(), time, Reverse(&deployment.name)))
        };
        if let Some(candidate) = rank(route.current.as_ref(), route.current_changed_time)
            && Some(candidate) > current
        {
            current = Some(candidate);
            config.current_version = route.current.as_ref().map(version);
            config.current_version_changed_time = route.current_changed_time;
            config.current_version_revision_number = route.revision_number;
        }
        if let Some(candidate) = rank(route.ramping.as_ref(), route.ramp_percentage_changed_time)
            && Some(candidate) > ramp
        {
            ramp = Some(candidate);
            config.ramping_version = route.ramping.as_ref().map(version);
            config.ramping_version_percentage = route.ramp_percentage;
            config.ramping_to_unversioned = route.ramping.is_none() && route.ramp_percentage > 0.0;
            config.ramping_version_percentage_changed_time = route.ramp_percentage_changed_time;
            config.ramping_version_revision_number = route.revision_number;
        }
    }
    answer
}

/// Explicit matching partitions share the root queue's routing and membership.
pub(crate) fn task_queue_family_name(task_queue: &str) -> &str {
    let Some(physical) = task_queue.strip_prefix("/_sys/") else {
        return task_queue;
    };
    let Some((family, partition)) = physical.rsplit_once('/') else {
        return task_queue;
    };
    if family.is_empty() || partition.parse::<u32>().is_err() {
        task_queue
    } else {
        family
    }
}

fn apply_compute_config_change(
    compute_config: &mut ComputeConfig,
    updates: &BTreeMap<String, ComputeConfigScalingGroupUpdate>,
    removals: &BTreeSet<String>,
) -> Result<(), RegistryError> {
    validate_compute_config_change(updates, removals)?;
    for (name, update) in updates {
        // A new group is inserted wholesale and its update_mask is ignored; the mask only
        // has meaning for an existing group (selecting which sub-fields to overwrite).
        // Documented proto semantics for ComputeConfigScalingGroupUpdate.
        if !compute_config.scaling_groups.contains_key(name) {
            compute_config
                .scaling_groups
                .insert(name.clone(), update.scaling_group.clone());
            continue;
        }
        // Empty mask on an existing group is a no-op (no fields selected for update).
        if update.update_mask.is_empty() {
            continue;
        }

        let existing = compute_config
            .scaling_groups
            .get_mut(name)
            .expect("scaling group present: validated by validate_compute_config_change");
        for path in &update.update_mask {
            match path.as_str() {
                "task_queue_types" => {
                    existing.task_queue_types = update.scaling_group.task_queue_types.clone();
                }
                "provider" => {
                    existing.provider = update.scaling_group.provider.clone();
                }
                "provider.type" => {
                    provider_mut(existing).provider_type = update
                        .scaling_group
                        .provider
                        .as_ref()
                        .map(|provider| provider.provider_type.clone())
                        .unwrap_or_default();
                }
                "provider.details" => {
                    provider_mut(existing).details = update
                        .scaling_group
                        .provider
                        .as_ref()
                        .and_then(|provider| provider.details.clone());
                }
                "provider.nexus_endpoint" => {
                    provider_mut(existing).nexus_endpoint = update
                        .scaling_group
                        .provider
                        .as_ref()
                        .map(|provider| provider.nexus_endpoint.clone())
                        .unwrap_or_default();
                }
                "scaler" => {
                    existing.scaler = update.scaling_group.scaler.clone();
                }
                "scaler.type" => {
                    scaler_mut(existing).scaler_type = update
                        .scaling_group
                        .scaler
                        .as_ref()
                        .map(|scaler| scaler.scaler_type.clone())
                        .unwrap_or_default();
                }
                "scaler.details" => {
                    scaler_mut(existing).details = update
                        .scaling_group
                        .scaler
                        .as_ref()
                        .and_then(|scaler| scaler.details.clone());
                }
                _ => unreachable!("compute config mask path was validated before apply"),
            }
        }
    }
    for name in removals {
        compute_config.scaling_groups.remove(name);
    }
    Ok(())
}

/// The payloads that a scaling group carries.
fn compute_details(group: &ComputeConfigScalingGroup) -> impl Iterator<Item = &Payload> {
    let provider = group.provider.as_ref().and_then(|p| p.details.as_ref());
    let scaler = group.scaler.as_ref().and_then(|s| s.details.as_ref());
    provider.into_iter().chain(scaler)
}

fn provider_mut(scaling_group: &mut ComputeConfigScalingGroup) -> &mut ComputeProvider {
    scaling_group
        .provider
        .get_or_insert_with(ComputeProvider::default)
}

fn scaler_mut(scaling_group: &mut ComputeConfigScalingGroup) -> &mut ComputeScaler {
    scaling_group
        .scaler
        .get_or_insert_with(ComputeScaler::default)
}

fn is_accepted_compute_config_mask_path(path: &str) -> bool {
    matches!(
        path,
        "task_queue_types"
            | "provider"
            | "provider.type"
            | "provider.details"
            | "provider.nexus_endpoint"
            | "scaler"
            | "scaler.type"
            | "scaler.details"
    )
}

fn validate_metadata_change(
    upserts: &BTreeMap<String, Payload>,
    removals: &BTreeSet<String>,
) -> Result<(), RegistryError> {
    for key in upserts.keys() {
        validate_non_empty_key(key, "metadata key")?;
    }
    for key in removals {
        validate_non_empty_key(key, "metadata key")?;
        if upserts.contains_key(key) {
            return Err(RegistryError::InvalidArgument(format!(
                "metadata key {key:?} cannot be both upserted and removed"
            )));
        }
    }
    Ok(())
}

fn validate_non_empty_key(key: &str, label: &str) -> Result<(), RegistryError> {
    if key.is_empty() {
        Err(RegistryError::InvalidArgument(format!(
            "{label} cannot be empty"
        )))
    } else {
        Ok(())
    }
}

fn effective_request_id(
    request_id: &str,
    identities: &dyn tokeira_types::IdentitySource,
) -> String {
    if request_id.is_empty() {
        identities.next_uuid().to_string()
    } else {
        request_id.to_string()
    }
}

/// Whether a deployment record was created lazily by a versioned worker poll
/// rather than an explicit `CreateWorkerDeployment`. v1.32.0 keys this off the
/// stored create request id carrying [`AUTO_CREATE_REQUEST_ID_PREFIX`]
/// (`client.go:1294 @ v1.32.0`).
fn is_auto_created(record: &StoredWorkerDeployment) -> bool {
    record
        .create_request_ids
        .iter()
        .any(|id| id.starts_with(AUTO_CREATE_REQUEST_ID_PREFIX))
}

/// A poll identifies the worker to the service, but leaves the modifier
/// empty. A routing update with start supplies its own modifier on success.
/// service/worker/workerdeployment/client.go:376-379,867-879,987-995,1537-1545 @ v1.32.0
fn auto_created_deployment(
    namespace_id: NamespaceId,
    deployment_name: &DeploymentName,
    now: OffsetDateTime,
) -> StoredWorkerDeployment {
    StoredWorkerDeployment {
        namespace_id,
        name: deployment_name.clone(),
        create_time: now,
        queue_routing: Default::default(),
        routing_config: StoredRoutingConfig::default(),
        last_modifier_identity: String::new(),
        manager_identity: None,
        routing_config_update_state: RoutingConfigUpdateState::Completed,
        versions: BTreeMap::new(),
        conflict_token: ConflictToken::default(),
        public_conflict_token: None,
        create_request_ids: BTreeSet::from([format!(
            "{AUTO_CREATE_REQUEST_ID_PREFIX}{}",
            deployment_name.0
        )]),
    }
}

fn auto_polled_version(
    cmd: &RegisterPolledDeployment,
    now: OffsetDateTime,
    auto_request_id: &str,
) -> StoredVersion {
    StoredVersion {
        build_id: cmd.build_id.clone(),
        // Even a refused first queue leaves this summary inactive.
        // service/worker/workerdeployment/workflow.go:687-691,721-750 @ v1.32.0
        status: WorkerDeploymentVersionStatus::Inactive,
        create_time: now,
        routing_changed_time: None,
        current_since_time: None,
        ramping_since_time: None,
        first_activation_time: None,
        last_current_time: None,
        last_deactivation_time: None,
        ramp_percentage: 0.0,
        drainage_info: None,
        metadata: VersionMetadata::default(),
        compute_config: ComputeConfig::default(),
        // service/worker/workerdeployment/client.go:1604-1610,2033-2037 @ v1.32.0
        last_modifier_identity: String::new(),
        polled_task_queues: BTreeSet::new(),
        create_request_ids: BTreeSet::from([auto_request_id.to_string()]),
        compute_config_request_ids: BTreeSet::new(),
    }
}

fn request_id_set(request_id: &str) -> BTreeSet<String> {
    if request_id.is_empty() {
        BTreeSet::new()
    } else {
        BTreeSet::from([request_id.to_string()])
    }
}

fn request_id_matches(request_ids: &BTreeSet<String>, request_id: &str) -> bool {
    // An empty request_id never matches a stored one: empty means "no idempotency key
    // supplied", so it can never dedupe against a prior request.
    !request_id.is_empty() && request_ids.contains(request_id)
}

fn validate_supplied_conflict_token(
    supplied: Option<ConflictToken>,
    current: ConflictToken,
) -> Result<(), RegistryError> {
    // Setters bypass this check for exact repeats. Deletes also call
    // this helper. An omitted token leaves only the repository generation
    // to fence concurrent writers.
    // service/worker/workerdeployment/workflow.go:796-804,1250-1256,1305-1310 @ v1.32.0
    if supplied.is_some_and(|token| token != current) {
        Err(RegistryError::FailedPrecondition(
            "conflict token mismatch".to_string(),
        ))
    } else {
        Ok(())
    }
}

/// The manager gates routing writes and user deletions only. Reassigning
/// the manager is guarded by the conflict token alone.
/// service/worker/workerdeployment/workflow.go:821-823,1181-1184,1250-1258,1317-1319 @ v1.32.0
fn validate_manager_identity(
    deployment: &StoredWorkerDeployment,
    identity: &str,
) -> Result<(), RegistryError> {
    if deployment
        .manager_identity
        .as_ref()
        .is_some_and(|manager| manager != identity)
    {
        Err(RegistryError::FailedPrecondition(format!(
            // service/worker/workerdeployment/util.go:103 @ v1.32.0
            "ManagerIdentity '{}' is set and does not match user identity '{}'; \
             to proceed, set your own identity as the ManagerIdentity, remove the \
             ManagerIdentity, or wait for the other client to do so",
            deployment.manager_identity.as_deref().unwrap_or_default(),
            identity
        )))
    } else {
        Ok(())
    }
}

fn clamp_page_size(page_size: i32) -> usize {
    // Non-positive and over-max page sizes are clamped to the server max rather than
    // rejected, matching `workflow_handler.go:4195 @ v1.32.0`.
    match usize::try_from(page_size) {
        Ok(size) if (1..=MAX_DEPLOYMENT_PAGE_SIZE).contains(&size) => size,
        _ => MAX_DEPLOYMENT_PAGE_SIZE,
    }
}

fn encode_page_token(deployment_name: &DeploymentName) -> String {
    deployment_name.0.clone()
}

fn decode_page_token(token: &str) -> Option<DeploymentName> {
    (!token.is_empty()).then(|| DeploymentName(token.to_string()))
}

#[cfg(test)]
mod tests {
    mod compute_status;
    mod queue_routing;
    mod registration;
    mod routing_updates;
    mod shared_forms;
    mod version_pollers;

    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        task::Poll,
        time::{Duration as StdDuration, Instant},
    };
    use tokeira_storage::WriteFence;

    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokeira_kernel::{
        BasicKernel, Command, Kernel, LoadedRun, StartRequest, TerminateRequest,
        WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
        state::{VersioningOverride, WorkerDeploymentVersionRef},
    };
    use tokeira_storage::{
        CommitResult, ComputeConfig, ComputeConfigScalingGroup, ComputeProvider, ComputeScaler,
        DeploymentTaskQueueType, DrainageInfo, InMemoryStore, StoredVersion, VersionDrainageStatus,
        VersionMetadata, WorkerDeploymentRepository, WorkerDeploymentVersionStatus,
        test_hooks::{StoreFault, repository::backend_fault},
    };
    use tokeira_types::{
        Memo, NamespaceId, Payloads, RequestContext, RequestId, RunId, RunKey, SearchAttributes,
        TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
    };
    use tokio::{sync::Notify, task::JoinSet};

    #[cfg(feature = "conformance")]
    use tokeira_conformance::OverrideValue;

    use crate::{RuntimeShutdownHandle, WorkerVersionQueue};

    use super::*;

    #[derive(Debug)]
    struct FixedClock(OffsetDateTime);

    impl Clock for FixedClock {
        fn now(&self) -> OffsetDateTime {
            self.0
        }
    }

    #[derive(Debug)]
    struct AdjustableClock(Mutex<OffsetDateTime>);

    impl AdjustableClock {
        fn advance(&self, duration: Duration) {
            let mut now = self.0.lock().expect("test clock lock poisoned");
            *now += duration;
        }
    }

    impl Clock for AdjustableClock {
        fn now(&self) -> OffsetDateTime {
            *self.0.lock().expect("test clock lock poisoned")
        }
    }

    #[derive(Debug, Default)]
    struct RecordingReconcileSink(Mutex<Vec<ControllerInstanceKey>>);

    impl WorkerComputeReconcileSink for RecordingReconcileSink {
        fn try_reconcile(&self, key: ControllerInstanceKey) -> crate::ObserveResult {
            self.0
                .lock()
                .expect("recording reconcile-sink lock poisoned")
                .push(key);
            crate::ObserveResult::Accepted
        }
    }

    fn registry_with_store() -> (DeploymentRegistry, Arc<InMemoryStore>) {
        registry_with_store_at(OffsetDateTime::UNIX_EPOCH)
    }

    fn registry_with_store_at(now: OffsetDateTime) -> (DeploymentRegistry, Arc<InMemoryStore>) {
        let store = Arc::new(InMemoryStore::default());
        let registry = registry_for_store_at(store.clone(), now);
        (registry, store)
    }

    fn registry_for_store_at(store: Arc<InMemoryStore>, now: OffsetDateTime) -> DeploymentRegistry {
        let repository: Arc<dyn WorkerDeploymentRepository> = store.clone();
        let run_repository: Arc<dyn RunRepository> = store.clone();
        DeploymentRegistry::with_clock_and_repositories(
            repository,
            run_repository,
            WorkerRegistry::default(),
            Arc::new(FixedClock(now)),
        )
    }

    fn create_cmd(namespace_id: NamespaceId, name: &str, request_id: &str) -> CreateDeployment {
        CreateDeployment {
            namespace_id,
            deployment_name: DeploymentName(name.to_string()),
            request_id: request_id.to_string(),
            identity: "operator-a".to_string(),
        }
    }

    fn delete_cmd(
        namespace_id: NamespaceId,
        name: &str,
        conflict_token: Option<ConflictToken>,
    ) -> DeleteDeployment {
        DeleteDeployment {
            namespace_id,
            deployment_name: DeploymentName(name.to_string()),
            conflict_token,
        }
    }

    fn list_cmd(
        namespace_id: NamespaceId,
        page_size: i32,
        next_page_token: String,
    ) -> ListDeployments {
        ListDeployments {
            namespace_id,
            page_size,
            next_page_token,
        }
    }

    fn create_version_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        request_id: &str,
    ) -> CreateVersion {
        CreateVersion {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: BuildId(build_id.to_string()),
            compute_config: ComputeConfig::default(),
            request_id: request_id.to_string(),
            identity: "operator-a".to_string(),
        }
    }

    fn register_polled_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        task_queue: &str,
        task_queue_type: DeploymentTaskQueueType,
    ) -> RegisterPolledDeployment {
        RegisterPolledDeployment {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: BuildId(build_id.to_string()),
            task_queue: task_queue.to_string(),
            task_queue_type,
            identity: "worker-a".to_string(),
        }
    }

    fn describe_version_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        version: &str,
        report_task_queue_stats: bool,
    ) -> DescribeVersion {
        DescribeVersion {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            version: version.to_string(),
            report_task_queue_stats,
        }
    }

    fn delete_version_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        version: &str,
        skip_drainage: bool,
    ) -> DeleteVersion {
        DeleteVersion {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            version: version.to_string(),
            skip_drainage,
            conflict_token: None,
            identity: "operator-a".to_string(),
        }
    }

    fn delete_version_cmd_with_auth(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        conflict_token: Option<ConflictToken>,
        identity: &str,
    ) -> DeleteVersion {
        DeleteVersion {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            version: String::new(),
            skip_drainage: false,
            conflict_token,
            identity: identity.to_string(),
        }
    }

    fn set_current_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        conflict_token: Option<ConflictToken>,
    ) -> SetCurrent {
        SetCurrent {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            conflict_token,
            identity: "operator-a".to_string(),
            allow_no_pollers: false,
            ignore_missing_task_queues: true,
        }
    }

    fn set_ramping_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        ramping_percentage: f32,
        conflict_token: Option<ConflictToken>,
    ) -> SetRamping {
        SetRamping {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            ramping_percentage,
            conflict_token,
            identity: "operator-a".to_string(),
            allow_no_pollers: false,
            ignore_missing_task_queues: true,
        }
    }

    fn set_manager_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        new_manager_identity: Option<NewManagerIdentity>,
        conflict_token: Option<ConflictToken>,
        identity: &str,
    ) -> SetManager {
        SetManager {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            new_manager_identity,
            conflict_token,
            identity: identity.to_string(),
        }
    }

    fn compute_update_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        request_id: &str,
    ) -> UpdateComputeConfig {
        UpdateComputeConfig {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            updates: BTreeMap::new(),
            removals: BTreeSet::new(),
            request_id: request_id.to_string(),
            identity: "operator-a".to_string(),
        }
    }

    fn validate_compute_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
    ) -> ValidateComputeConfig {
        ValidateComputeConfig {
            namespace_name: "payments".into(),
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            updates: BTreeMap::new(),
            removals: BTreeSet::new(),
            identity: "operator-a".to_string(),
        }
    }

    fn metadata_cmd(
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: Option<&str>,
        version: &str,
    ) -> UpdateMetadata {
        UpdateMetadata {
            namespace_id,
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: build_id.map(|value| BuildId(value.to_string())),
            version: version.to_string(),
            upsert_entries: BTreeMap::new(),
            remove_entries: BTreeSet::new(),
            identity: "operator-a".to_string(),
        }
    }

    fn scaling_group(provider_type: &str, scaler_type: &str) -> ComputeConfigScalingGroup {
        // Every scaler fixture uses a valid JSON object because update-mask tests may
        // retain `scaler.type = no-sync` while replacing only `scaler.details`.
        let scaler_details = Payload {
            data: br#"{"scale_up_backlog_threshold":1}"#.to_vec(),
            metadata: BTreeMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
            external_payloads: Vec::new(),
        };
        ComputeConfigScalingGroup {
            task_queue_types: vec![DeploymentTaskQueueType::Workflow],
            provider: Some(ComputeProvider {
                provider_type: provider_type.to_string(),
                details: Some(Payload::new(format!("provider-{provider_type}"))),
                nexus_endpoint: format!("https://{provider_type}.example.com"),
            }),
            scaler: Some(ComputeScaler {
                scaler_type: scaler_type.to_string(),
                details: Some(scaler_details),
            }),
        }
    }

    fn deployment_key(namespace_id: NamespaceId, name: &str) -> DeploymentKey {
        DeploymentKey {
            namespace_id,
            deployment_name: DeploymentName(name.to_string()),
        }
    }

    async fn add_polled_task_queue(
        store: &InMemoryStore,
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        task_queue: &str,
    ) {
        let key = deployment_key(namespace_id, deployment_name);
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        record
            .versions
            .get_mut(&BuildId(build_id.to_string()))
            .unwrap()
            .polled_task_queues
            .insert(VersionTaskQueue {
                name: task_queue.to_string(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
        store.put_deployment(record, Some(expected)).await.unwrap();
    }

    #[tokio::test]
    async fn pinned_query_blackhole_requires_matching_workflow_poller() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let (registry, store) = registry_with_store_at(now);
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(
                namespace_id,
                "deployment-a",
                "create-deployment",
            ))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "create-version",
            ))
            .await
            .unwrap();

        let key = deployment_key(namespace_id, "deployment-a");
        let mut deployment = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = deployment.conflict_token;
        let version = deployment
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap();
        version.status = WorkerDeploymentVersionStatus::Drained;
        version.drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Drained,
            last_changed_time: now,
            last_checked_time: now,
        });
        store
            .put_deployment(deployment, Some(expected))
            .await
            .unwrap();

        let queue = TaskQueueName("queue-a".to_string());
        assert!(
            registry
                .pinned_query_is_blackholed(namespace_id, &queue, "deployment-a", "build-a")
                .await
                .unwrap()
        );

        let poll = |worker: &str, task_queue: &str, task_class| {
            registry.worker_registry().register(
                WorkerVersionQueue {
                    namespace_id,
                    task_queue: TaskQueueName(task_queue.to_string()),
                    task_class,
                    deployment: DeploymentId("deployment-a".to_string()),
                    build_id: RuntimeBuildId("build-a".to_string()),
                },
                WorkerIdentity(worker.to_string()),
                now,
            );
        };
        poll("activity", "queue-a", WorkerTaskClass::Activity);
        poll("nexus", "queue-a", WorkerTaskClass::Nexus);
        poll("other-queue", "queue-b", WorkerTaskClass::Workflow);
        assert!(
            registry
                .pinned_query_is_blackholed(namespace_id, &queue, "deployment-a", "build-a")
                .await
                .unwrap()
        );

        poll("workflow", "queue-a", WorkerTaskClass::Workflow);
        assert!(
            !registry
                .pinned_query_is_blackholed(namespace_id, &queue, "deployment-a", "build-a")
                .await
                .unwrap()
        );
    }

    /// The run that can't be read is closed and was pinned to another version, but only
    /// its state could say so.
    #[tokio::test]
    async fn a_damaged_run_keeps_a_version_draining_and_fails_no_call() {
        let store = Arc::new(InMemoryStore::default());
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let registry = DeploymentRegistry::with_clock_and_repositories(
            store.clone(),
            store.clone(),
            WorkerRegistry::default(),
            clock.clone(),
        );
        let ns = NamespaceId::new();
        for build in ["a", "b"] {
            let mut current = set_current_cmd(ns, "d", Some(build), None);
            current.allow_no_pollers = true;
            registry.set_current_version(current).await.unwrap();
        }
        let run_key = seed_open_pinned_workflow(&store, ns, "other", "x", "q", "w").await;
        close_workflow(&store, run_key, "terminate").await;
        let LoadedRun::Existing(sound) = store.load_run(run_key).await.unwrap() else {
            panic!("the closed run is stored")
        };
        store.replace_state_blob(run_key, Vec::new()).await;

        let key = deployment_key(ns, "d");
        let drainage = async || {
            let stored = store.load_deployment(&key).await.unwrap().unwrap();
            let version = &stored.versions[&BuildId("a".into())];
            (version.status, version.drainage_info.clone().unwrap())
        };
        let queue = TaskQueueName("q".into());
        for call in ["describe", "list", "query"] {
            clock.advance(DRAINAGE_REFRESH_INTERVAL);
            match call {
                "describe" => drop(registry.describe_deployment(key.clone()).await.unwrap()),
                "list" => {
                    let page = list_cmd(ns, 10, String::new());
                    let page = registry.list_deployments(page).await.unwrap();
                    assert_eq!(page.deployments.len(), 1);
                }
                _ => {
                    let query = registry.pinned_query_is_blackholed(ns, &queue, "d", "a");
                    assert!(!query.await.unwrap());
                }
            }
            let checked = DrainageInfo {
                status: VersionDrainageStatus::Draining,
                last_changed_time: OffsetDateTime::UNIX_EPOCH,
                last_checked_time: clock.now(),
            };
            assert_eq!(
                drainage().await,
                (WorkerDeploymentVersionStatus::Draining, checked),
                "{call}"
            );
        }

        let repaired = tokeira_storage::codec::encode_workflow_state(&sound).unwrap();
        store.replace_state_blob(run_key, repaired).await;
        clock.advance(DRAINAGE_REFRESH_INTERVAL);
        registry.describe_deployment(key.clone()).await.unwrap();
        assert_eq!(drainage().await.0, WorkerDeploymentVersionStatus::Drained);
    }

    /// Two nodes check a version. The one that still found an open workflow stores its
    /// answer last.
    #[tokio::test]
    async fn a_late_check_leaves_a_drained_version_drained() {
        let store = Arc::new(ReactivationStore::default());
        let runs = store.inner.clone();
        let ns = NamespaceId::new();
        let setup = registry_for_store_at(runs.clone(), OffsetDateTime::UNIX_EPOCH);
        let due = OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD;
        for build in ["a", "b"] {
            let mut current = set_current_cmd(ns, "d", Some(build), None);
            current.allow_no_pollers = true;
            setup.set_current_version(current).await.unwrap();
        }
        let run_key = seed_open_pinned_workflow(&runs, ns, "d", "a", "q", "w").await;
        let late = DeploymentRegistry::with_clock_and_repositories(
            store.clone(),
            runs.clone(),
            WorkerRegistry::default(),
            Arc::new(FixedClock(due)),
        );

        let key = deployment_key(ns, "d");
        let late_check = late.describe_deployment(key.clone());
        tokio::pin!(late_check);
        tokio::select! {
            _ = &mut late_check => panic!("the check has an answer to store"),
            () = store.writing.notified() => {}
        }
        close_workflow(&runs, run_key, "terminate").await;
        let next = registry_for_store_at(runs.clone(), due);
        next.describe_deployment(key.clone()).await.unwrap();
        store.release.notify_one();
        tokio::select! {
            view = &mut late_check => drop(view.unwrap()),
            () = store.writing.notified() => panic!("the late check stores its answer again"),
        }

        let stored = runs.load_deployment(&key).await.unwrap().unwrap();
        let version = &stored.versions[&BuildId("a".into())];
        assert_eq!(version.status, WorkerDeploymentVersionStatus::Drained);
        let drained = DrainageInfo {
            status: VersionDrainageStatus::Drained,
            last_changed_time: due,
            last_checked_time: due,
        };
        assert_eq!(version.drainage_info, Some(drained));
    }

    async fn seed_open_pinned_workflow(
        store: &InMemoryStore,
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        task_queue: &str,
        workflow_id: &str,
    ) -> RunKey {
        let run_id = RunId::new();
        let workflow_id_value = workflow_id.to_string();
        let workflow_id = WorkflowId(workflow_id_value.clone());
        let run_key = RunKey::derive(namespace_id, &workflow_id, run_id);
        let start = StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key,
            namespace_id,
            workflow_id,
            run_id,
            workflow_type: WorkflowType("wf-type".to_string()),
            task_queue: TaskQueueName(task_queue.to_string()),
            deployment: Some(DeploymentId(deployment_name.to_string())),
            build_id: Some(RuntimeBuildId(build_id.to_string())),
            versioning_override: Some(VersioningOverride::Pinned {
                version: WorkerDeploymentVersionRef {
                    deployment_name: deployment_name.to_string(),
                    build_id: build_id.to_string(),
                },
            }),
            workflow_start_delay: None,
            client_cron_schedule: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            conflict_policy: WorkflowIdConflictPolicy::Fail,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: Some(run_id),
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: RequestId(format!("start-{build_id}-{workflow_id_value}")),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::UNIX_EPOCH,
            },
            now: OffsetDateTime::UNIX_EPOCH,
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        };
        let transition = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap();
        assert!(matches!(
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
        run_key
    }

    async fn close_workflow(store: &InMemoryStore, run_key: RunKey, request_id: &str) {
        let loaded = store.load_run(run_key).await.unwrap();
        let terminate = TerminateRequest {
            first_execution_run_id: None,
            reason: "drainage-test".to_string(),
            details: None,
            identity: "operator-a".to_string(),
            links: Vec::new(),
            request: RequestContext {
                request_id: RequestId(request_id.to_string()),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::UNIX_EPOCH,
            },
            now: OffsetDateTime::UNIX_EPOCH,
        };
        let transition = BasicKernel
            .apply(loaded, Command::Terminate(terminate))
            .unwrap();
        assert!(matches!(
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
    }

    #[derive(Clone, Copy, Debug)]
    enum ManagerPropertyOp {
        SetManager,
        SetCurrent,
        SetRamping,
        DeleteVersion,
    }

    fn manager_property_op(index: u8) -> ManagerPropertyOp {
        match index {
            0 => ManagerPropertyOp::SetManager,
            1 => ManagerPropertyOp::SetCurrent,
            2 => ManagerPropertyOp::SetRamping,
            _ => ManagerPropertyOp::DeleteVersion,
        }
    }

    fn manager_identity_arm(index: u8) -> NewManagerIdentity {
        match index {
            0 => NewManagerIdentity::ManagerIdentity("next-manager".to_string()),
            1 => NewManagerIdentity::ManagerIdentity(String::new()),
            _ => NewManagerIdentity::SelfIdentity,
        }
    }

    #[derive(Clone, Debug)]
    enum MetadataOp {
        Upsert { key_index: u8, value_index: u8 },
        Remove { key_index: u8 },
        Overlap { key_index: u8 },
    }

    fn arb_metadata_op() -> impl Strategy<Value = MetadataOp> {
        prop_oneof![
            (0u8..5, 0u8..20).prop_map(|(key_index, value_index)| MetadataOp::Upsert {
                key_index,
                value_index,
            }),
            (0u8..5).prop_map(|key_index| MetadataOp::Remove { key_index }),
            (0u8..5).prop_map(|key_index| MetadataOp::Overlap { key_index }),
        ]
    }

    fn metadata_key(index: u8) -> String {
        format!("key-{index}")
    }

    fn metadata_payload(index: u8) -> Payload {
        Payload::new(format!("value-{index}"))
    }

    #[derive(Clone, Debug)]
    enum ComputeConfigOp {
        Update { group_index: u8, mask_index: u8 },
        Remove { group_index: u8 },
        InvalidOverlap { group_index: u8 },
        Validate { group_index: u8, invalid_mask: bool },
    }

    fn arb_compute_config_op() -> impl Strategy<Value = ComputeConfigOp> {
        prop_oneof![
            (0u8..4, 0u8..5).prop_map(|(group_index, mask_index)| {
                ComputeConfigOp::Update {
                    group_index,
                    mask_index,
                }
            }),
            (0u8..4).prop_map(|group_index| ComputeConfigOp::Remove { group_index }),
            (0u8..4).prop_map(|group_index| ComputeConfigOp::InvalidOverlap { group_index }),
            (0u8..4, any::<bool>()).prop_map(|(group_index, invalid_mask)| {
                ComputeConfigOp::Validate {
                    group_index,
                    invalid_mask,
                }
            }),
        ]
    }

    fn compute_group_name(index: u8) -> String {
        format!("group-{index}")
    }

    fn compute_update(
        group: ComputeConfigScalingGroup,
        mask_index: u8,
    ) -> ComputeConfigScalingGroupUpdate {
        let update_mask = match mask_index {
            0 => Vec::new(),
            1 => vec!["provider.type".to_string()],
            2 => vec!["provider".to_string()],
            3 => vec!["scaler".to_string(), "task_queue_types".to_string()],
            _ => vec!["provider.details".to_string(), "scaler.details".to_string()],
        };
        ComputeConfigScalingGroupUpdate {
            scaling_group: group,
            update_mask,
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum CasMutationKind {
        SetCurrent,
        SetRamping,
        SetManager,
    }

    #[derive(Clone, Copy, Debug)]
    enum CasTokenMode {
        Nil,
        Current,
        Stale,
    }

    fn cas_token(mode: CasTokenMode, current: ConflictToken) -> Option<ConflictToken> {
        match mode {
            CasTokenMode::Nil => None,
            CasTokenMode::Current => Some(current),
            CasTokenMode::Stale => Some(ConflictToken::from_generation(current.generation() + 100)),
        }
    }

    #[derive(Clone, Debug)]
    enum RoutingOp {
        SetCurrent { target_index: u8 },
        SetRamping { target_index: u8, percentage: f32 },
    }

    fn arb_routing_op() -> impl Strategy<Value = RoutingOp> {
        prop_oneof![
            (0u8..4).prop_map(|target_index| RoutingOp::SetCurrent { target_index }),
            (0u8..4, -10i32..111i32).prop_map(|(target_index, percentage)| {
                RoutingOp::SetRamping {
                    target_index,
                    percentage: percentage as f32,
                }
            }),
        ]
    }

    fn routing_target(target_index: u8) -> Option<String> {
        (target_index < 3).then(|| model_build_id(target_index))
    }

    #[derive(Clone, Debug)]
    enum VersionCrudOp {
        Create {
            deployment_index: u8,
            build_index: u8,
            request_index: u8,
        },
        Describe {
            deployment_index: u8,
            build_index: u8,
            report_stats: bool,
        },
        Delete {
            deployment_index: u8,
            build_index: u8,
            precondition: VersionDeletePrecondition,
        },
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum VersionDeletePrecondition {
        None,
        Current,
        Ramping,
        Draining,
    }

    #[derive(Clone, Debug, Default)]
    struct ModelVersion {
        create_request_ids: BTreeSet<String>,
    }

    fn arb_version_crud_op() -> impl Strategy<Value = VersionCrudOp> {
        prop_oneof![
            (0u8..2, 0u8..5, 0u8..4).prop_map(|(deployment_index, build_index, request_index)| {
                VersionCrudOp::Create {
                    deployment_index,
                    build_index,
                    request_index,
                }
            },),
            (0u8..2, 0u8..5, any::<bool>()).prop_map(
                |(deployment_index, build_index, report_stats)| VersionCrudOp::Describe {
                    deployment_index,
                    build_index,
                    report_stats,
                },
            ),
            (0u8..2, 0u8..5, 0u8..4).prop_map(
                |(deployment_index, build_index, precondition_index)| {
                    let precondition = match precondition_index {
                        0 => VersionDeletePrecondition::None,
                        1 => VersionDeletePrecondition::Current,
                        2 => VersionDeletePrecondition::Ramping,
                        _ => VersionDeletePrecondition::Draining,
                    };
                    VersionCrudOp::Delete {
                        deployment_index,
                        build_index,
                        precondition,
                    }
                },
            ),
        ]
    }

    async fn prepare_version_delete_precondition(
        store: &InMemoryStore,
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
        precondition: VersionDeletePrecondition,
    ) {
        let key = deployment_key(namespace_id, deployment_name);
        let Some(mut record) = store.load_deployment(&key).await.unwrap() else {
            return;
        };
        if !record.versions.contains_key(&BuildId(build_id.to_string())) {
            return;
        }

        let expected = record.conflict_token;
        let version_key = WorkerDeploymentVersionKey {
            deployment_name: DeploymentName(deployment_name.to_string()),
            build_id: BuildId(build_id.to_string()),
        };
        record.routing_config.current_version = None;
        record.routing_config.ramping_version = None;
        let version = record.versions.get_mut(&version_key.build_id).unwrap();
        version.status = WorkerDeploymentVersionStatus::Created;
        version.drainage_info = None;
        match precondition {
            VersionDeletePrecondition::None => {}
            VersionDeletePrecondition::Current => {
                record.routing_config.current_version = Some(version_key);
            }
            VersionDeletePrecondition::Ramping => {
                record.routing_config.ramping_version = Some(version_key);
            }
            VersionDeletePrecondition::Draining => {
                version.status = WorkerDeploymentVersionStatus::Draining;
                version.drainage_info = Some(DrainageInfo {
                    status: VersionDrainageStatus::Draining,
                    last_changed_time: OffsetDateTime::UNIX_EPOCH,
                    last_checked_time: OffsetDateTime::UNIX_EPOCH,
                });
            }
        }
        store.put_deployment(record, Some(expected)).await.unwrap();
    }

    #[derive(Clone, Debug)]
    enum DeploymentCrudOp {
        Create {
            name_index: u8,
            request_index: u8,
        },
        Describe {
            name_index: u8,
        },
        Delete {
            name_index: u8,
            token_mode: DeleteTokenMode,
        },
        InjectVersion {
            name_index: u8,
            build_index: u8,
        },
    }

    #[derive(Clone, Copy, Debug)]
    enum DeleteTokenMode {
        None,
        Current,
        Stale,
    }

    #[derive(Clone, Debug, Default)]
    struct ModelDeployment {
        create_request_ids: BTreeSet<String>,
        build_ids: BTreeSet<String>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RegistryErrorKind {
        Internal,
        DeploymentVersionNotReady,
        RegistrationCancelled,
        StorageClosed,
        UnknownForm,
        Conflicts,
        RoutingUnavailable,
        RoutingTimedOut,
        PollersUnknown,
        AlreadyExists,
        NotFound,
        FailedPrecondition,
        ResourceExhausted,
        Store,
        InvalidArgument,
        UpgradeNotFinished,
    }

    fn arb_deployment_crud_op() -> impl Strategy<Value = DeploymentCrudOp> {
        prop_oneof![
            (0u8..5, 0u8..4).prop_map(|(name_index, request_index)| {
                DeploymentCrudOp::Create {
                    name_index,
                    request_index,
                }
            }),
            (0u8..5).prop_map(|name_index| DeploymentCrudOp::Describe { name_index }),
            (0u8..5, 0u8..3).prop_map(|(name_index, token_index)| {
                let token_mode = match token_index {
                    0 => DeleteTokenMode::None,
                    1 => DeleteTokenMode::Current,
                    _ => DeleteTokenMode::Stale,
                };
                DeploymentCrudOp::Delete {
                    name_index,
                    token_mode,
                }
            }),
            (0u8..5, 0u8..3).prop_map(|(name_index, build_index)| {
                DeploymentCrudOp::InjectVersion {
                    name_index,
                    build_index,
                }
            }),
        ]
    }

    fn model_deployment_name(index: u8) -> String {
        format!("deployment-{index}")
    }

    fn model_request_id(index: u8) -> String {
        match index {
            0 => String::new(),
            _ => format!("request-{index}"),
        }
    }

    fn model_build_id(index: u8) -> String {
        format!("build-{index}")
    }

    fn registry_error_kind(error: &RegistryError) -> RegistryErrorKind {
        match error {
            RegistryError::Internal(_) => RegistryErrorKind::Internal,
            RegistryError::DeploymentVersionNotReady => {
                RegistryErrorKind::DeploymentVersionNotReady
            }
            RegistryError::RegistrationCancelled => RegistryErrorKind::RegistrationCancelled,
            RegistryError::StorageClosed(_) => RegistryErrorKind::StorageClosed,
            RegistryError::UnknownForm(_) => RegistryErrorKind::UnknownForm,
            RegistryError::Conflicts(_) => RegistryErrorKind::Conflicts,
            RegistryError::RoutingUnavailable => RegistryErrorKind::RoutingUnavailable,
            RegistryError::RoutingTimedOut => RegistryErrorKind::RoutingTimedOut,
            RegistryError::PollersUnknown(_) => RegistryErrorKind::PollersUnknown,
            RegistryError::AlreadyExists => RegistryErrorKind::AlreadyExists,
            RegistryError::AlreadyExistsAutoCreated => RegistryErrorKind::AlreadyExists,
            RegistryError::NotFound => RegistryErrorKind::NotFound,
            RegistryError::NotFoundMessage(_) => RegistryErrorKind::NotFound,
            RegistryError::FailedPrecondition(_) => RegistryErrorKind::FailedPrecondition,
            RegistryError::DeploymentLimitReached(_)
            | RegistryError::RegistrationLimitReached(_)
            | RegistryError::ResourceExhausted(_) => RegistryErrorKind::ResourceExhausted,
            RegistryError::StoreUnavailable(_) | RegistryError::StoreAtCapacity(_) => {
                RegistryErrorKind::Store
            }
            RegistryError::InvalidArgument(_) => RegistryErrorKind::InvalidArgument,
            RegistryError::UpgradeNotFinished(_) => RegistryErrorKind::UpgradeNotFinished,
        }
    }

    #[test]
    fn a_store_that_failed_never_looks_like_a_refused_request() {
        let outage = backend_fault::<()>(StoreFault::TimeoutBeforeApply).unwrap_err();
        assert!(matches!(
            RegistryError::from_storage_error(outage.context("loading")),
            RegistryError::StoreUnavailable(message) if message.ends_with("loading")
        ));
        let full = anyhow::anyhow!("pool timed out").context(PersistenceCapacityExhausted);
        assert_eq!(
            RegistryError::from_storage_error(full),
            RegistryError::StoreAtCapacity(PersistenceCapacityExhausted)
        );
        assert_eq!(
            RegistryError::from_storage_error(StorageClosed.into()),
            RegistryError::StorageClosed(StorageClosed)
        );
        // Another try can succeed, and nothing was written.
        let refused = backend_fault::<()>(StoreFault::SerializationConflict).unwrap_err();
        assert!(matches!(
            RegistryError::from_storage_error(refused.context("every try was refused")),
            RegistryError::Conflicts(_)
        ));
        let later = UnknownStoredForm {
            kind: "worker deployment suffix",
            found: 9,
        };
        assert_eq!(
            RegistryError::from_storage_error(later.clone().into()),
            RegistryError::UnknownForm(later)
        );
        let damaged = anyhow::anyhow!("it ends too early").context("a record can't be read");
        assert!(matches!(
            RegistryError::from_storage_error(damaged),
            RegistryError::Internal(message)
                if message.ends_with("a record can't be read: it ends too early")
        ));
    }

    async fn inject_model_version(
        store: &InMemoryStore,
        namespace_id: NamespaceId,
        deployment_name: &str,
        build_id: &str,
    ) {
        let key = deployment_key(namespace_id, deployment_name);
        let Some(mut record) = store.load_deployment(&key).await.unwrap() else {
            return;
        };
        let expected = record.conflict_token;
        record
            .versions
            .insert(BuildId(build_id.to_string()), stored_version(build_id));
        store.put_deployment(record, Some(expected)).await.unwrap();
    }

    async fn current_delete_token(
        registry: &DeploymentRegistry,
        namespace_id: NamespaceId,
        deployment_name: &str,
        token_mode: DeleteTokenMode,
    ) -> Option<ConflictToken> {
        match token_mode {
            DeleteTokenMode::None => None,
            DeleteTokenMode::Current => registry
                .describe_deployment(deployment_key(namespace_id, deployment_name))
                .await
                .ok()
                .map(|deployment| deployment.conflict_token),
            DeleteTokenMode::Stale => Some(ConflictToken::from_generation(u64::MAX)),
        }
    }

    async fn assert_deployment_model_matches_registry(
        registry: &DeploymentRegistry,
        namespace_id: NamespaceId,
        model: &BTreeMap<String, ModelDeployment>,
        seen_names: &BTreeSet<String>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        for name in seen_names {
            let described = registry
                .describe_deployment(deployment_key(namespace_id, name))
                .await;
            match model.get(name) {
                Some(expected) => {
                    let described = described.map_err(|error| {
                        TestCaseError::fail(format!(
                            "expected deployment {name:?}, got error {error:?}"
                        ))
                    })?;
                    prop_assert_eq!(described.name, DeploymentName(name.clone()));
                    let actual_build_ids: BTreeSet<_> = described
                        .versions
                        .iter()
                        .map(|version| version.build_id.0.clone())
                        .collect();
                    prop_assert_eq!(&actual_build_ids, &expected.build_ids);
                }
                None => {
                    let error = described.unwrap_err();
                    prop_assert_eq!(registry_error_kind(&error), RegistryErrorKind::NotFound);
                }
            }
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: worker-deployments, Property 19: task-queue admission counts queue
        // families independent of type, and cap recovery evicts the oldest Version that
        // satisfies every ordinary deletion precondition.
        #[test]
        fn property_poll_admission_limits_and_oldest_eligible_eviction(
            queue_observations in proptest::collection::vec((0u8..12, any::<bool>()), 0..50),
            eligibility in proptest::collection::vec(any::<bool>(), 1..24)
                .prop_filter("at least one Version must be eligible", |values| values.iter().any(|value| *value)),
        ) {
            let mut queue_version = stored_version("queue-build");
            for (family, workflow) in &queue_observations {
                queue_version.polled_task_queues.insert(VersionTaskQueue {
                    name: format!("queue-{family}"),
                    task_queue_type: if *workflow {
                        DeploymentTaskQueueType::Workflow
                    } else {
                        DeploymentTaskQueueType::Activity
                    },
                });
            }
            let expected_families = queue_observations
                .iter()
                .map(|(family, _)| family)
                .collect::<BTreeSet<_>>()
                .len();
            prop_assert_eq!(task_queue_family_count(&queue_version), expected_families);

            let namespace_id = NamespaceId::new();
            let deployment_name = DeploymentName("deployment-a".to_string());
            let mut deployment = StoredWorkerDeployment {
                namespace_id,
                name: deployment_name.clone(),
                create_time: OffsetDateTime::UNIX_EPOCH,
                queue_routing: Default::default(),
                routing_config: StoredRoutingConfig::default(),
                last_modifier_identity: "operator-a".to_string(),
                manager_identity: None,
                routing_config_update_state: RoutingConfigUpdateState::Completed,
                versions: BTreeMap::new(),
                conflict_token: ConflictToken::default(),
                public_conflict_token: None,
                create_request_ids: BTreeSet::new(),
            };
            let expected_eviction_index = eligibility
                .iter()
                .position(|eligible| *eligible)
                .expect("strategy guarantees an eligible Version");
            for (index, eligible) in eligibility.iter().enumerate() {
                let build_id = format!("build-{index}");
                let mut version = stored_version(&build_id);
                version.create_time = OffsetDateTime::UNIX_EPOCH + Duration::seconds(index as i64);
                if !eligible {
                    version.status = WorkerDeploymentVersionStatus::Draining;
                    version.drainage_info = Some(DrainageInfo {
                        status: VersionDrainageStatus::Draining,
                        last_changed_time: OffsetDateTime::UNIX_EPOCH,
                        last_checked_time: OffsetDateTime::UNIX_EPOCH,
                    });
                }
                deployment.versions.insert(BuildId(build_id), version);
            }

            let (registry, _) = registry_with_store();
            let removed = try_delete_oldest_eligible_version(
                &mut deployment,
                &mut registry.version_pollers(),
                OffsetDateTime::UNIX_EPOCH,
            );
            prop_assert!(removed);
            prop_assert_eq!(deployment.versions.len(), eligibility.len() - 1);
            let expected_eviction = BuildId(format!("build-{expected_eviction_index}"));
            prop_assert!(!deployment.versions.contains_key(&expected_eviction));
        }

        // Feature: worker-deployments, Property 15
        // Version-only writes preserve the deployment's modifier.
        #[test]
        fn property_identity_propagation(
            op_index in 0u8..7,
            identity_index in 0u8..20,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, _) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                let identity = format!("operator-{identity_index}");

                if op_index == 0 {
                    let created = registry
                        .create_deployment(CreateDeployment {
                            namespace_id,
                            deployment_name: DeploymentName(deployment_name.to_string()),
                            request_id: "request-a".to_string(),
                            identity: identity.clone(),
                        })
                        .await
                        .map_err(|error| TestCaseError::fail(format!("create deployment failed: {error:?}")))?;
                    prop_assert_eq!(created.last_modifier_identity, identity);
                    return Ok::<(), proptest::test_runner::TestCaseError>(());
                }

                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        deployment_name,
                        "build-a",
                        "version-request-a",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                if op_index == 2 || op_index == 4 || op_index == 5 || op_index == 6 {
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            "build-b",
                            "version-request-b",
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed second version failed: {error:?}")))?;
                }

                match op_index {
                    1 => {
                        let mut cmd = create_version_cmd(
                            namespace_id,
                            deployment_name,
                            "build-new",
                            "version-request-new",
                        );
                        cmd.identity = identity.clone();
                        registry.create_version(cmd).await.map_err(|error| {
                            TestCaseError::fail(format!("create version failed: {error:?}"))
                        })?;
                        let version = registry
                            .describe_version(describe_version_cmd(
                                namespace_id,
                                deployment_name,
                                Some("build-new"),
                                "",
                                false,
                            ))
                            .await
                            .unwrap();
                        prop_assert_eq!(version.record.last_modifier_identity, identity.clone());
                    }
                    2 => {
                        registry
                            .set_current_version(SetCurrent {
                                identity: identity.clone(),
                                ..set_current_cmd(namespace_id, deployment_name, Some("build-b"), None)
                            })
                            .await
                            .map_err(|error| TestCaseError::fail(format!("set current failed: {error:?}")))?;
                    }
                    3 => {
                        registry
                            .set_ramping_version(SetRamping {
                                identity: identity.clone(),
                                ..set_ramping_cmd(namespace_id, deployment_name, Some("build-a"), 10.0, None)
                            })
                            .await
                            .map_err(|error| TestCaseError::fail(format!("set ramping failed: {error:?}")))?;
                    }
                    4 => {
                        registry
                            .delete_version(DeleteVersion {
                                identity: identity.clone(),
                                ..delete_version_cmd(namespace_id, deployment_name, Some("build-b"), "", true)
                            })
                            .await
                            .map_err(|error| TestCaseError::fail(format!("delete version failed: {error:?}")))?;
                    }
                    5 => {
                        let mut cmd = compute_update_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-b"),
                            "compute-request",
                        );
                        cmd.identity = identity.clone();
                        cmd.updates.insert(
                            "primary".to_string(),
                            compute_update(scaling_group("test-invoke", "no-sync"), 1),
                        );
                        registry.update_compute_config(cmd).await.map_err(|error| {
                            TestCaseError::fail(format!("update compute failed: {error:?}"))
                        })?;
                        let version = registry
                            .describe_version(describe_version_cmd(
                                namespace_id,
                                deployment_name,
                                Some("build-b"),
                                "",
                                false,
                            ))
                            .await
                            .unwrap();
                        prop_assert_eq!(version.record.last_modifier_identity, identity.clone());
                    }
                    6 => {
                        let mut cmd = metadata_cmd(namespace_id, deployment_name, Some("build-b"), "");
                        cmd.identity = identity.clone();
                        cmd.upsert_entries.insert("key".to_string(), Payload::new("value"));
                        let response = registry.update_version_metadata(cmd).await.map_err(|error| {
                            TestCaseError::fail(format!("update metadata failed: {error:?}"))
                        })?;
                        prop_assert_eq!(response.last_modifier_identity, identity.clone());
                    }
                    _ => unreachable!(),
                }

                let deployment = registry
                    .describe_deployment(deployment_key(namespace_id, deployment_name))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("describe deployment failed: {error:?}")))?;
                let expected = if matches!(op_index, 1 | 5 | 6) { "operator-a" } else { &identity };
                prop_assert_eq!(deployment.last_modifier_identity, expected);

                let manager = registry
                    .set_manager(set_manager_cmd(
                        namespace_id,
                        deployment_name,
                        Some(NewManagerIdentity::SelfIdentity),
                        None,
                        "self-manager",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("self manager failed: {error:?}")))?;
                prop_assert_eq!(manager.deployment.manager_identity.as_deref(), Some("self-manager"));

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 16: a request rejected for any reason
        // leaves durable state byte-identical (no partial mutation).
        #[test]
        fn property_no_mutation_on_rejected_request(
            rejection_index in 0u8..8,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        deployment_name,
                        "build-a",
                        "version-request-a",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                let key = deployment_key(namespace_id, deployment_name);

                if rejection_index == 5 {
                    registry
                        .set_manager(set_manager_cmd(
                            namespace_id,
                            deployment_name,
                            Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                            None,
                            "operator-a",
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed manager failed: {error:?}")))?;
                }
                if rejection_index == 6 {
                    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
                    let expected = record.conflict_token;
                    if let Some(version) = record.versions.get_mut(&BuildId("build-a".to_string())) {
                        version.status = WorkerDeploymentVersionStatus::Draining;
                        version.drainage_info = Some(DrainageInfo {
                            status: VersionDrainageStatus::Draining,
                            last_changed_time: OffsetDateTime::UNIX_EPOCH,
                            last_checked_time: OffsetDateTime::UNIX_EPOCH,
                        });
                    }
                    for index in 1..MAX_VERSIONS_PER_DEPLOYMENT {
                        let build_id = format!("build-extra-{index}");
                        let mut version = stored_version(&build_id);
                        version.status = WorkerDeploymentVersionStatus::Draining;
                        version.drainage_info = Some(DrainageInfo {
                            status: VersionDrainageStatus::Draining,
                            last_changed_time: OffsetDateTime::UNIX_EPOCH,
                            last_checked_time: OffsetDateTime::UNIX_EPOCH,
                        });
                        record.versions.insert(BuildId(build_id), version);
                    }
                    store.put_deployment(record, Some(expected)).await.unwrap();
                }

                let before = store.load_deployment(&key).await.unwrap();
                let result = match rejection_index {
                    0 => registry
                        .set_ramping_version(set_ramping_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-a"),
                            -1.0,
                            None,
                        ))
                        .await
                        .map(|_| ()),
                    1 => registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            "missing-deployment",
                            "build-a",
                            "request-missing",
                        ))
                        .await,
                    2 => registry
                        .set_current_version(set_current_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-a"),
                            Some(ConflictToken::from_generation(u64::MAX)),
                        ))
                        .await
                        .map(|_| ()),
                    3 => registry
                        .create_deployment(create_cmd(namespace_id, deployment_name, "request-b"))
                        .await
                        .map(|_| ()),
                    4 => {
                        let mut cmd = metadata_cmd(namespace_id, deployment_name, Some("build-a"), "");
                        cmd.upsert_entries.insert("key".to_string(), Payload::new("value"));
                        cmd.remove_entries.insert("key".to_string());
                        registry.update_version_metadata(cmd).await.map(|_| ())
                    }
                    5 => registry
                        .set_current_version(SetCurrent {
                            identity: "operator-b".to_string(),
                            ..set_current_cmd(namespace_id, deployment_name, Some("build-a"), None)
                        })
                        .await
                        .map(|_| ()),
                    6 => registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            "overflow-build",
                            "overflow-request",
                        ))
                        .await,
                    _ => registry
                        .delete_version(delete_version_cmd(
                            namespace_id,
                            deployment_name,
                            Some("missing-build"),
                            "",
                            false,
                        ))
                        .await,
                };

                if rejection_index == 7 {
                    result.map_err(|error| {
                        TestCaseError::fail(format!("missing delete should no-op: {error:?}"))
                    })?;
                } else {
                    prop_assert!(result.is_err());
                }
                let after = store.load_deployment(&key).await.unwrap();
                prop_assert_eq!(after, before);

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 11: drainage follows DRAINING (open pinned
        // workflows remain) → DRAINED (none remain), and is cleared while current/ramping.
        #[test]
        fn property_drainage_lifecycle(
            has_open_pinned in any::<bool>(),
            close_before_refresh in any::<bool>(),
            reactivate_as_ramping in any::<bool>(),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                for build_id in ["build-a", "build-b"] {
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            build_id,
                            &format!("version-request-{build_id}"),
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                }
                registry
                    .set_current_version(set_current_cmd(
                        namespace_id,
                        deployment_name,
                        Some("build-a"),
                        None,
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("initial current failed: {error:?}")))?;
                let run_key = if has_open_pinned {
                    Some(
                        seed_open_pinned_workflow(
                            &store,
                            namespace_id,
                            deployment_name,
                            "build-a",
                            "workflow-tq",
                            "workflow-a",
                        )
                        .await,
                    )
                } else {
                    None
                };

                let promoted = registry
                    .set_current_version(set_current_cmd(
                        namespace_id,
                        deployment_name,
                        Some("build-b"),
                        None,
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("promote current failed: {error:?}")))?;
                let old = promoted
                    .deployment
                    .versions
                    .iter()
                    .find(|version| version.build_id == BuildId("build-a".to_string()))
                    .unwrap();
                // Demotion is synchronously Draining regardless of open pinned
                // workflows; the Draining→Drained transition only happens on the
                // explicit drainage refresh below, not at the routing change.
                prop_assert_eq!(
                    old.record.drainage_info.as_ref().unwrap().status,
                    VersionDrainageStatus::Draining
                );
                prop_assert!(!matches!(
                    old.record.status,
                    WorkerDeploymentVersionStatus::Current | WorkerDeploymentVersionStatus::Ramping
                ));

                if close_before_refresh
                    && let Some(run_key) = run_key {
                        close_workflow(&store, run_key, "terminate-drainage").await;
                    }
                let refreshed = registry
                    .refresh_version_drainage(
                        namespace_id,
                        DeploymentName(deployment_name.to_string()),
                        BuildId("build-a".to_string()),
                    )
                    .await
                    .map_err(|error| TestCaseError::fail(format!("drainage refresh failed: {error:?}")))?;
                let expected_after_refresh = if has_open_pinned && !close_before_refresh {
                    VersionDrainageStatus::Draining
                } else {
                    VersionDrainageStatus::Drained
                };
                prop_assert_eq!(
                    refreshed.record.drainage_info.as_ref().unwrap().status,
                    expected_after_refresh
                );
                prop_assert_eq!(
                    refreshed.record.drainage_info.as_ref().unwrap().last_checked_time,
                    OffsetDateTime::UNIX_EPOCH
                );

                if reactivate_as_ramping {
                    let ramping = registry
                        .set_ramping_version(set_ramping_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-a"),
                            25.0,
                            None,
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("reactivate ramping failed: {error:?}")))?;
                    let reactivated = ramping
                        .deployment
                        .versions
                        .iter()
                        .find(|version| version.build_id == BuildId("build-a".to_string()))
                        .unwrap();
                    prop_assert_eq!(reactivated.record.status, WorkerDeploymentVersionStatus::Ramping);
                    prop_assert!(reactivated.record.drainage_info.is_none());
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 10: a set manager_identity gates
        // set-current/set-ramping/delete-version, while SetManager itself is gated only by
        // the conflict token.
        #[test]
        fn property_manager_identity_and_authorization(
            initial_manager_set in any::<bool>(),
            op_index in 0u8..4,
            identity_matches in any::<bool>(),
            manager_arm_index in 0u8..3,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, _) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                for build_id in ["build-a", "build-b", "build-c"] {
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            build_id,
                            &format!("version-request-{build_id}"),
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                }
                let mut expected_manager: Option<String> = None;
                if initial_manager_set {
                    registry
                        .set_manager(set_manager_cmd(
                            namespace_id,
                            deployment_name,
                            Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                            None,
                            "operator-a",
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed manager failed: {error:?}")))?;
                    expected_manager = Some("manager-a".to_string());
                }

                let op = manager_property_op(op_index);
                let identity = if identity_matches {
                    expected_manager.as_deref().unwrap_or("operator-a")
                } else {
                    "operator-b"
                };

                match op {
                    ManagerPropertyOp::SetManager => {
                        let previous = expected_manager.clone();
                        let arm = manager_identity_arm(manager_arm_index);
                        let outcome = registry
                            .set_manager(set_manager_cmd(
                                namespace_id,
                                deployment_name,
                                Some(arm.clone()),
                                None,
                                identity,
                            ))
                            .await
                            .map_err(|error| TestCaseError::fail(format!("set-manager failed: {error:?}")))?;
                        let expected = match arm {
                            NewManagerIdentity::ManagerIdentity(value) if value.is_empty() => None,
                            NewManagerIdentity::ManagerIdentity(value) => Some(value),
                            NewManagerIdentity::SelfIdentity => Some(identity.to_string()),
                        };
                        prop_assert_eq!(outcome.previous_manager_identity, previous);
                        prop_assert_eq!(outcome.deployment.manager_identity, expected);
                    }
                    ManagerPropertyOp::SetCurrent => {
                        let result = registry
                            .set_current_version(SetCurrent {
                                identity: identity.to_string(),
                                ..set_current_cmd(
                                    namespace_id,
                                    deployment_name,
                                    Some("build-a"),
                                    None,
                                )
                            })
                            .await;
                        if initial_manager_set && !identity_matches {
                            let error = result.unwrap_err();
                            prop_assert_eq!(
                                registry_error_kind(&error),
                                RegistryErrorKind::FailedPrecondition
                            );
                        } else {
                            result.map_err(|error| {
                                TestCaseError::fail(format!("set-current failed: {error:?}"))
                            })?;
                        }
                    }
                    ManagerPropertyOp::SetRamping => {
                        let result = registry
                            .set_ramping_version(SetRamping {
                                identity: identity.to_string(),
                                ..set_ramping_cmd(
                                    namespace_id,
                                    deployment_name,
                                    Some("build-b"),
                                    10.0,
                                    None,
                                )
                            })
                            .await;
                        if initial_manager_set && !identity_matches {
                            let error = result.unwrap_err();
                            prop_assert_eq!(
                                registry_error_kind(&error),
                                RegistryErrorKind::FailedPrecondition
                            );
                        } else {
                            result.map_err(|error| {
                                TestCaseError::fail(format!("set-ramping failed: {error:?}"))
                            })?;
                        }
                    }
                    ManagerPropertyOp::DeleteVersion => {
                        let result = registry
                            .delete_version(DeleteVersion {
                                identity: identity.to_string(),
                                ..delete_version_cmd(
                                    namespace_id,
                                    deployment_name,
                                    Some("build-c"),
                                    "",
                                    true,
                                )
                            })
                            .await;
                        if initial_manager_set && !identity_matches {
                            let error = result.unwrap_err();
                            prop_assert_eq!(
                                registry_error_kind(&error),
                                RegistryErrorKind::FailedPrecondition
                            );
                        } else {
                            result.map_err(|error| {
                                TestCaseError::fail(format!("delete-version failed: {error:?}"))
                            })?;
                        }
                    }
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 9: metadata upserts/removes converge to a
        // reference key-value model and the response returns the full stored entries.
        #[test]
        fn property_version_metadata_crud(
            ops in proptest::collection::vec(arb_metadata_op(), 1..80),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, _) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                let build_id = "build-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        deployment_name,
                        build_id,
                        "version-request-a",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                let mut model = BTreeMap::<String, Payload>::new();

                for op in ops {
                    match op {
                        MetadataOp::Upsert {
                            key_index,
                            value_index,
                        } => {
                            let key = metadata_key(key_index);
                            let value = metadata_payload(value_index);
                            let mut cmd = metadata_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                "",
                            );
                            cmd.upsert_entries.insert(key.clone(), value.clone());
                            let response = registry.update_version_metadata(cmd).await.map_err(|error| {
                                TestCaseError::fail(format!("metadata upsert failed: {error:?}"))
                            })?;
                            model.insert(key, value);
                            prop_assert_eq!(&response.metadata.entries, &model);
                        }
                        MetadataOp::Remove { key_index } => {
                            let key = metadata_key(key_index);
                            let mut cmd = metadata_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                "",
                            );
                            cmd.remove_entries.insert(key.clone());
                            let response = registry.update_version_metadata(cmd).await.map_err(|error| {
                                TestCaseError::fail(format!("metadata remove failed: {error:?}"))
                            })?;
                            model.remove(&key);
                            prop_assert_eq!(&response.metadata.entries, &model);
                        }
                        MetadataOp::Overlap { key_index } => {
                            let key = metadata_key(key_index);
                            let mut cmd = metadata_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                "",
                            );
                            cmd.upsert_entries.insert(key.clone(), metadata_payload(0));
                            cmd.remove_entries.insert(key);
                            let error = registry.update_version_metadata(cmd).await.unwrap_err();
                            prop_assert_eq!(
                                registry_error_kind(&error),
                                RegistryErrorKind::InvalidArgument
                            );
                        }
                    }
                    let described = registry
                        .describe_version(describe_version_cmd(
                            namespace_id,
                            deployment_name,
                            Some(build_id),
                            "",
                            false,
                        ))
                        .await
                        .map_err(|error| {
                            TestCaseError::fail(format!("describe version failed: {error:?}"))
                        })?;
                    prop_assert_eq!(&described.record.metadata.entries, &model);
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 8: compute-config updates obey update_mask
        // semantics, and Validate leaves stored state byte-identical without a Version lookup.
        #[test]
        fn property_compute_config_update_and_validate(
            ops in proptest::collection::vec(arb_compute_config_op(), 1..80),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                let build_id = "build-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        deployment_name,
                        build_id,
                        "version-request-a",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                let mut model = ComputeConfig::default();
                let mut request_index = 0usize;

                for op in ops {
                    match op {
                        ComputeConfigOp::Update {
                            group_index,
                            mask_index,
                        } => {
                            let name = compute_group_name(group_index);
                            let providers = [
                                "aws-lambda",
                                "aws-ecs",
                                "subprocess",
                                "k8s",
                                "gcp-cloud-run",
                                "test-invoke",
                                "test-worker-set",
                            ];
                            let scalers = ["no-sync", "rate-based"];
                            let mut group = scaling_group(
                                    providers[request_index % providers.len()],
                                    scalers[request_index % scalers.len()],
                                );
                            group.task_queue_types = match group_index {
                                0 => vec![DeploymentTaskQueueType::Workflow],
                                1 => vec![DeploymentTaskQueueType::Activity],
                                2 => vec![DeploymentTaskQueueType::Nexus],
                                _ => Vec::new(),
                            };
                            let update = compute_update(group, mask_index);
                            let mut updates = BTreeMap::new();
                            updates.insert(name.clone(), update.clone());
                            let removals = BTreeSet::new();
                            let mut cmd = compute_update_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                &format!("compute-request-{request_index}"),
                            );
                            cmd.updates = updates.clone();
                            registry.update_compute_config(cmd).await.map_err(|error| {
                                TestCaseError::fail(format!("compute update failed: {error:?}"))
                            })?;
                            apply_compute_config_change(&mut model, &updates, &removals).unwrap();
                            request_index += 1;
                        }
                        ComputeConfigOp::Remove { group_index } => {
                            let name = compute_group_name(group_index);
                            let mut removals = BTreeSet::new();
                            removals.insert(name);
                            let updates = BTreeMap::new();
                            let mut cmd = compute_update_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                &format!("compute-request-{request_index}"),
                            );
                            cmd.removals = removals.clone();
                            registry.update_compute_config(cmd).await.map_err(|error| {
                                TestCaseError::fail(format!("compute remove failed: {error:?}"))
                            })?;
                            apply_compute_config_change(&mut model, &updates, &removals).unwrap();
                            request_index += 1;
                        }
                        ComputeConfigOp::InvalidOverlap { group_index } => {
                            let name = compute_group_name(group_index);
                            let mut updates = BTreeMap::new();
                            updates.insert(
                                name.clone(),
                                compute_update(scaling_group("invalid", "invalid"), 1),
                            );
                            let removals = BTreeSet::from([name]);
                            let before = store
                                .load_deployment(&deployment_key(namespace_id, deployment_name))
                                .await
                                .unwrap();
                            let mut cmd = compute_update_cmd(
                                namespace_id,
                                deployment_name,
                                Some(build_id),
                                &format!("compute-request-{request_index}"),
                            );
                            cmd.updates = updates;
                            cmd.removals = removals;
                            let error = registry.update_compute_config(cmd).await.unwrap_err();
                            prop_assert_eq!(
                                registry_error_kind(&error),
                                RegistryErrorKind::InvalidArgument
                            );
                            let after = store
                                .load_deployment(&deployment_key(namespace_id, deployment_name))
                                .await
                                .unwrap();
                            prop_assert_eq!(after, before);
                        }
                        ComputeConfigOp::Validate {
                            group_index,
                            invalid_mask,
                        } => {
                            let before = store
                                .load_deployment(&deployment_key(namespace_id, deployment_name))
                                .await
                                .unwrap();
                            let name = compute_group_name(group_index);
                            let mut cmd = validate_compute_cmd(
                                namespace_id,
                                deployment_name,
                                Some("missing-build"),
                            );
                            cmd.updates.insert(
                                name,
                                ComputeConfigScalingGroupUpdate {
                                    scaling_group: scaling_group("test-invoke", "no-sync"),
                                    update_mask: if invalid_mask {
                                        vec!["provider.unknown".to_string()]
                                    } else {
                                        vec!["provider.type".to_string()]
                                    },
                                },
                            );
                            let result = registry.validate_compute_config(cmd).await;
                            if invalid_mask {
                                let error = result.unwrap_err();
                                prop_assert_eq!(
                                    registry_error_kind(&error),
                                    RegistryErrorKind::InvalidArgument
                                );
                            } else {
                                result.map_err(|error| {
                                    TestCaseError::fail(format!("validate compute failed: {error:?}"))
                                })?;
                            }
                            let after = store
                                .load_deployment(&deployment_key(namespace_id, deployment_name))
                                .await
                                .unwrap();
                            prop_assert_eq!(after, before);
                        }
                    }

                    let described = registry
                        .describe_version(describe_version_cmd(
                            namespace_id,
                            deployment_name,
                            Some(build_id),
                            "",
                            false,
                        ))
                        .await
                        .map_err(|error| {
                            TestCaseError::fail(format!("describe version failed: {error:?}"))
                        })?;
                    prop_assert_eq!(&described.record.compute_config, &model);
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-compute-controller, Property 2: eligibility is deterministic and mutation-atomic
        #[test]
        fn property_worker_compute_validation_is_registry_atomic(
            remote in any::<bool>(),
            provider_mode in 0u8..3,
            scaler_mode in 0u8..4,
            task_types in proptest::collection::btree_set(0u8..3, 0..=3),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                registry
                    .create_deployment(create_cmd(
                        namespace_id,
                        "deployment-a",
                        "create-deployment",
                    ))
                    .await
                    .map_err(|error| {
                        TestCaseError::fail(format!("seed deployment failed: {error:?}"))
                    })?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        "deployment-a",
                        "build-a",
                        "create-version",
                    ))
                    .await
                    .map_err(|error| {
                        TestCaseError::fail(format!("seed version failed: {error:?}"))
                    })?;

                let provider_type = match provider_mode {
                    0 => "aws-lambda",
                    1 => "implementation-specific",
                    _ => "",
                };
                let scaler = match scaler_mode {
                    0 => None,
                    1 => Some(ComputeScaler {
                        scaler_type: "no-sync".to_owned(),
                        details: None,
                    }),
                    2 => Some(ComputeScaler {
                        scaler_type: "rate-based".to_owned(),
                        details: None,
                    }),
                    _ => Some(ComputeScaler {
                        scaler_type: "unknown".to_owned(),
                        details: None,
                    }),
                };
                let task_queue_types = task_types
                    .into_iter()
                    .map(|value| match value {
                        0 => DeploymentTaskQueueType::Workflow,
                        1 => DeploymentTaskQueueType::Activity,
                        _ => DeploymentTaskQueueType::Nexus,
                    })
                    .collect::<Vec<_>>();
                let group = ComputeConfigScalingGroup {
                    task_queue_types,
                    provider: Some(ComputeProvider {
                        provider_type: provider_type.to_owned(),
                        details: None,
                        nexus_endpoint: if remote {
                            "provider-endpoint".to_owned()
                        } else {
                            String::new()
                        },
                    }),
                    scaler,
                };
                let proposed = ComputeConfig {
                    scaling_groups: BTreeMap::from([("group".to_owned(), group.clone())]),
                };
                let first_validation =
                    crate::worker_compute::validate_compute_config(&proposed);
                prop_assert_eq!(
                    &first_validation,
                    &crate::worker_compute::validate_compute_config(&proposed)
                );

                let provider_valid = provider_mode == 0 || (remote && provider_mode == 1);
                let scaler_valid = scaler_mode < 3;
                let remote_has_scaler = !remote || scaler_mode != 0;
                let expected_valid = provider_valid && scaler_valid && remote_has_scaler;
                prop_assert_eq!(first_validation.is_ok(), expected_valid);

                let key = deployment_key(namespace_id, "deployment-a");
                let before = store.load_deployment(&key).await.unwrap();
                let mut cmd = compute_update_cmd(
                    namespace_id,
                    "deployment-a",
                    Some("build-a"),
                    "worker-compute-update",
                );
                cmd.updates.insert(
                    "group".to_owned(),
                    ComputeConfigScalingGroupUpdate {
                        scaling_group: group,
                        update_mask: Vec::new(),
                    },
                );
                let result = registry.update_compute_config(cmd).await;
                let after = store.load_deployment(&key).await.unwrap();

                if expected_valid {
                    result.map_err(|error| {
                        TestCaseError::fail(format!("valid update failed: {error:?}"))
                    })?;
                    prop_assert_ne!(&after, &before);
                    prop_assert_eq!(
                        &after
                            .as_ref()
                            .expect("deployment remains")
                            .versions
                            .get(&BuildId("build-a".to_owned()))
                            .expect("version remains")
                            .compute_config,
                        &proposed
                    );
                } else {
                    let error = result.expect_err("invalid update must fail");
                    prop_assert_eq!(
                        registry_error_kind(&error),
                        RegistryErrorKind::InvalidArgument
                    );
                    prop_assert_eq!(after, before);
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 20
        #[test]
        fn property_pinned_membership_cache_fidelity(
            initially_present in any::<bool>(),
            present_after_mutation in any::<bool>(),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let store = Arc::new(InMemoryStore::default());
                let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
                let repository: Arc<dyn WorkerDeploymentRepository> = store.clone();
                let run_repository: Arc<dyn RunRepository> = store.clone();
                let registry = DeploymentRegistry::with_clock_and_repositories(
                    repository,
                    run_repository,
                    WorkerRegistry::default(),
                    clock.clone(),
                );
                let namespace_id = NamespaceId::new();
                let ttl = Duration::seconds(1);
                if initially_present {
                    registry
                        .register_polled_deployment(register_polled_cmd(
                            namespace_id,
                            "deployment-a",
                            "build-a",
                            "queue-a",
                            DeploymentTaskQueueType::Workflow,
                        ))
                        .await
                        .unwrap();
                }

                let first = registry
                    .validate_pinned_workflow_version_with_ttl(
                        namespace_id,
                        "queue-a",
                        "deployment-a",
                        "build-a",
                        ttl,
                    )
                    .await;
                prop_assert_eq!(first.is_ok(), initially_present);

                match (initially_present, present_after_mutation) {
                    (false, true) => {
                        registry
                            .register_polled_deployment(register_polled_cmd(
                                namespace_id,
                                "deployment-a",
                                "build-a",
                                "queue-a",
                                DeploymentTaskQueueType::Workflow,
                            ))
                            .await
                            .unwrap();
                    }
                    (true, false) => {
                        let key = deployment_key(namespace_id, "deployment-a");
                        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
                        let expected = record.conflict_token;
                        record
                            .versions
                            .get_mut(&BuildId("build-a".to_string()))
                            .unwrap()
                            .polled_task_queues
                            .clear();
                        store.put_deployment(record, Some(expected)).await.unwrap();
                    }
                    (false, false) | (true, true) => {}
                }

                // Clones are public callers sharing the same runtime-scoped cache. A
                // membership mutation must remain invisible until the TTL boundary.
                let second = registry
                    .clone()
                    .validate_pinned_workflow_version_with_ttl(
                        namespace_id,
                        "queue-a",
                        "deployment-a",
                        "build-a",
                        ttl,
                    )
                    .await;
                prop_assert_eq!(second.is_ok(), initially_present);

                clock.advance(ttl);
                let refreshed = registry
                    .validate_pinned_workflow_version_with_ttl(
                        namespace_id,
                        "queue-a",
                        "deployment-a",
                        "build-a",
                        ttl,
                    )
                    .await;
                prop_assert_eq!(refreshed.is_ok(), present_after_mutation);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: v132-worker-deployments, Property 5: reactivation once per drained period
        // Concurrent writes advance the durable generation once per eligible period.
        #[test]
        fn reactivation_once_per_drained_period(
            periods in proptest::collection::vec((0u8..7, 0usize..6, any::<bool>()), 1..12),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let key = deployment_key(namespace_id, "d");
                let build = BuildId("b".into());
                registry.register_polled_deployment(register_polled_cmd(
                    namespace_id, "d", "b", "q", DeploymentTaskQueueType::Workflow,
                )).await.unwrap();
                let original = store.load_deployment(&key).await.unwrap().unwrap().versions[&build].clone();
                for (choice, count, enabled) in periods {
                    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
                    let expected = record.conflict_token;
                    let status = match choice {
                        0 => Some(WorkerDeploymentVersionStatus::Inactive),
                        1 => Some(WorkerDeploymentVersionStatus::Drained),
                        2 => Some(WorkerDeploymentVersionStatus::Current),
                        3 => Some(WorkerDeploymentVersionStatus::Ramping),
                        4 => Some(WorkerDeploymentVersionStatus::Draining),
                        5 => Some(WorkerDeploymentVersionStatus::Created),
                        _ => None,
                    };
                    if let Some(status) = status {
                        record.versions.insert(build.clone(), StoredVersion { status, ..original.clone() });
                    } else {
                        record.versions.remove(&build);
                    }
                    store.put_deployment(record, Some(expected)).await.unwrap();
                    let before = store.load_deployment(&key).await.unwrap().unwrap();
                    let mut calls = JoinSet::new();
                    for _ in 0..count {
                        let registry = registry.clone();
                        calls.spawn(async move {
                            registry.reactivate_pinned_version_with_policy(namespace_id, "d", "b", enabled).await
                        });
                    }
                    while let Some(result) = calls.join_next().await {
                        result.unwrap().unwrap();
                    }
                    let after = store.load_deployment(&key).await.unwrap().unwrap();
                    let moved = enabled && count > 0 && choice < 2;
                    if moved {
                        prop_assert_eq!(after.conflict_token.generation(), before.conflict_token.generation() + 1);
                        prop_assert_eq!(after.versions[&build].status, WorkerDeploymentVersionStatus::Draining);
                    } else {
                        prop_assert_eq!(after, before);
                    }
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 7: allow_no_pollers and
        // ignore_missing_task_queues gate set-current/set-ramping (NOT_FOUND vs auto-create,
        // and the missing-task-queue precondition).
        #[test]
        fn property_poller_presence_preconditions(
            use_ramping in any::<bool>(),
            target_exists in any::<bool>(),
            current_has_queue in any::<bool>(),
            target_has_queue in any::<bool>(),
            queue_has_pressure in any::<bool>(),
            allow_no_pollers in any::<bool>(),
            ignore_missing_task_queues in any::<bool>(),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                registry
                    .create_version(create_version_cmd(
                        namespace_id,
                        deployment_name,
                        "build-current",
                        "version-request-current",
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed current failed: {error:?}")))?;
                if target_exists {
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            "build-target",
                            "version-request-target",
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed target failed: {error:?}")))?;
                }
                if current_has_queue {
                    add_polled_task_queue(
                        &store,
                        namespace_id,
                        deployment_name,
                        "build-current",
                        "workflow-tq",
                    )
                    .await;
                }
                if target_exists && target_has_queue {
                    add_polled_task_queue(
                        &store,
                        namespace_id,
                        deployment_name,
                        "build-target",
                        "workflow-tq",
                    )
                    .await;
                }
                registry
                    .set_current_version(set_current_cmd(
                        namespace_id,
                        deployment_name,
                        Some("build-current"),
                        None,
                    ))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("initial set-current failed: {error:?}")))?;
                if current_has_queue && queue_has_pressure {
                    seed_open_pinned_workflow(
                        &store,
                        namespace_id,
                        deployment_name,
                        "build-current",
                        "workflow-tq",
                        "pressure-workflow",
                    )
                    .await;
                }

                let result = if use_ramping {
                    let mut cmd = set_ramping_cmd(
                        namespace_id,
                        deployment_name,
                        Some("build-target"),
                        10.0,
                        None,
                    );
                    cmd.allow_no_pollers = allow_no_pollers;
                    cmd.ignore_missing_task_queues = ignore_missing_task_queues;
                    registry.set_ramping_version(cmd).await.map(|_| ())
                } else {
                    let mut cmd = set_current_cmd(
                        namespace_id,
                        deployment_name,
                        Some("build-target"),
                        None,
                    );
                    cmd.allow_no_pollers = allow_no_pollers;
                    cmd.ignore_missing_task_queues = ignore_missing_task_queues;
                    registry.set_current_version(cmd).await.map(|_| ())
                };

                let missing_target = !target_exists && !allow_no_pollers;
                let target_covers_queue = target_exists && target_has_queue;
                let missing_task_queue = current_has_queue
                    && !target_covers_queue
                    && queue_has_pressure
                    && !ignore_missing_task_queues;
                match (missing_target, missing_task_queue) {
                    (true, _) => {
                        let error = result.unwrap_err();
                        prop_assert_eq!(registry_error_kind(&error), RegistryErrorKind::NotFound);
                    }
                    (false, true) => {
                        let error = result.unwrap_err();
                        let expected = if use_ramping {
                            "proposed ramping version 'deployment-a:build-target' is missing active task queues from the current version; these would become unversioned if it is set as the ramping version"
                        } else {
                            "proposed current version 'deployment-a:build-target' is missing active task queues from the current version; these would become unversioned if it is set as the current version"
                        };
                        prop_assert_eq!(error, RegistryError::FailedPrecondition(expected.to_string()));
                    }
                    (false, false) => {
                        result.map_err(|error| {
                            TestCaseError::fail(format!("poller precondition success case failed: {error:?}"))
                        })?;
                        let described = registry
                            .describe_version(describe_version_cmd(
                                namespace_id,
                                deployment_name,
                                Some("build-target"),
                                "",
                                false,
                            ))
                            .await
                            .map_err(|error| {
                                TestCaseError::fail(format!("target version missing after success: {error:?}"))
                            })?;
                        prop_assert_eq!(described.build_id, BuildId("build-target".to_string()));
                    }
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 6: a stale non-nil conflict token is
        // rejected with FAILED_PRECONDITION and leaves state unchanged; current/nil tokens
        // commit and yield a fresh distinct token.
        #[test]
        fn property_conflict_token_cas_rejects_stale_writes_without_mutation(
            mutation_index in 0u8..3,
            token_index in 0u8..3,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                for build_id in ["build-a", "build-b"] {
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            build_id,
                            &format!("version-request-{build_id}"),
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                }
                let key = deployment_key(namespace_id, deployment_name);
                let before = store.load_deployment(&key).await.unwrap().unwrap();
                let token_mode = match token_index {
                    0 => CasTokenMode::Nil,
                    1 => CasTokenMode::Current,
                    _ => CasTokenMode::Stale,
                };
                let token = cas_token(token_mode, before.public_conflict_token());
                let mutation = match mutation_index {
                    0 => CasMutationKind::SetCurrent,
                    1 => CasMutationKind::SetRamping,
                    _ => CasMutationKind::SetManager,
                };

                let result_token = match mutation {
                    CasMutationKind::SetCurrent => registry
                        .set_current_version(set_current_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-a"),
                            token,
                        ))
                        .await
                        .map(|outcome| outcome.conflict_token),
                    CasMutationKind::SetRamping => registry
                        .set_ramping_version(set_ramping_cmd(
                            namespace_id,
                            deployment_name,
                            Some("build-b"),
                            10.0,
                            token,
                        ))
                        .await
                        .map(|outcome| outcome.conflict_token),
                    CasMutationKind::SetManager => registry
                        .set_manager(set_manager_cmd(
                            namespace_id,
                            deployment_name,
                            Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                            token,
                            "operator-a",
                        ))
                        .await
                        .map(|outcome| outcome.conflict_token),
                };

                if matches!(token_mode, CasTokenMode::Stale) {
                    let error = result_token.unwrap_err();
                    prop_assert_eq!(
                        registry_error_kind(&error),
                        RegistryErrorKind::FailedPrecondition
                    );
                    let after = store.load_deployment(&key).await.unwrap().unwrap();
                    prop_assert_eq!(after, before);
                } else {
                    let result_token = result_token.map_err(|error| {
                        TestCaseError::fail(format!("CAS mutation failed: {error:?}"))
                    })?;
                    prop_assert_ne!(result_token, before.public_conflict_token());
                    let after = store.load_deployment(&key).await.unwrap().unwrap();
                    prop_assert_ne!(after, before);
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 5
        // Only a changed route advances the revision, including promotion in one write.
        #[test]
        fn property_routing_config_state_machine(
            ops in proptest::collection::vec(arb_routing_op(), 1..80),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, _) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let deployment_name = "deployment-a";
                registry
                    .create_deployment(create_cmd(namespace_id, deployment_name, "request-a"))
                    .await
                    .map_err(|error| TestCaseError::fail(format!("seed deployment failed: {error:?}")))?;
                for build_index in 0u8..3u8 {
                    let build_id = model_build_id(build_index);
                    registry
                        .create_version(create_version_cmd(
                            namespace_id,
                            deployment_name,
                            &build_id,
                            &format!("version-request-{build_id}"),
                        ))
                        .await
                        .map_err(|error| TestCaseError::fail(format!("seed version failed: {error:?}")))?;
                }

                let mut current: Option<String> = None;
                let mut ramping: Option<String> = None;
                let mut ramp_percentage = 0.0f32;
                let mut revision = 0i64;

                for op in ops {
                    match op {
                        RoutingOp::SetCurrent { target_index } => {
                            let target = routing_target(target_index);
                            let previous_current = current.clone();
                            let previous_ramping = ramping.clone();
                            let result = registry
                                .set_current_version(set_current_cmd(
                                    namespace_id,
                                    deployment_name,
                                    target.as_deref(),
                                    None,
                                ))
                                .await
                                .map_err(|error| {
                                    TestCaseError::fail(format!("set-current failed: {error:?}"))
                                })?;
                            prop_assert_eq!(
                                result.previous_current_version.map(|build| build.0),
                                previous_current
                            );
                            prop_assert_eq!(
                                result.previous_ramping_version.map(|build| build.0),
                                previous_ramping.clone()
                            );
                            if current != target {
                                revision += 1;
                            }
                            current = target;
                            if ramping == current && (ramping.is_some() || ramp_percentage > 0.0) {
                                ramping = None;
                                ramp_percentage = 0.0;
                            }
                            prop_assert_eq!(
                                result
                                    .deployment
                                    .routing_config
                                    .current_version
                                    .as_ref()
                                    .map(|version| version.build_id.0.as_str()),
                                current.as_deref()
                            );
                            prop_assert_eq!(
                                result
                                    .deployment
                                    .routing_config
                                    .ramping_version
                                    .as_ref()
                                    .map(|version| version.build_id.0.as_str()),
                                ramping.as_deref()
                            );
                            prop_assert_eq!(
                                result.deployment.routing_config.ramping_version_percentage,
                                ramp_percentage
                            );
                            prop_assert_eq!(result.deployment.routing_config.revision_number, revision);
                        }
                        RoutingOp::SetRamping {
                            target_index,
                            percentage,
                        } => {
                            let target = routing_target(target_index);
                            let previous_ramping = ramping.clone();
                            let previous_percentage = ramp_percentage;
                            let result = registry
                                .set_ramping_version(set_ramping_cmd(
                                    namespace_id,
                                    deployment_name,
                                    target.as_deref(),
                                    percentage,
                                    None,
                                ))
                                .await;
                            if !(0.0..=100.0).contains(&percentage) {
                                let error = result.unwrap_err();
                                prop_assert_eq!(
                                    registry_error_kind(&error),
                                    RegistryErrorKind::InvalidArgument
                                );
                                continue;
                            }
                            if target.is_some() && target == current {
                                let error = result.unwrap_err();
                                prop_assert_eq!(
                                    registry_error_kind(&error),
                                    RegistryErrorKind::FailedPrecondition
                                );
                                continue;
                            }
                            // A nil target with percentage > 0 ramps to *unversioned*
                            // workers (distinct from a nil target at 0%, which clears the
                            // ramp). It collides with an unversioned (nil) current and is
                            // rejected with FAILED_PRECONDITION (workflow.go @ v1.32.0).
                            let to_unversioned = target.is_none() && percentage > 0.0;
                            if to_unversioned && current.is_none() {
                                let error = result.unwrap_err();
                                prop_assert_eq!(
                                    registry_error_kind(&error),
                                    RegistryErrorKind::FailedPrecondition
                                );
                                continue;
                            }

                            let result = result.map_err(|error| {
                                TestCaseError::fail(format!("set-ramping failed: {error:?}"))
                            })?;
                            prop_assert_eq!(
                                result.previous_ramping_version.map(|build| build.0),
                                previous_ramping
                            );
                            prop_assert_eq!(result.previous_ramping_percentage, previous_percentage);
                            if ramping != target || ramp_percentage != percentage {
                                revision += 1;
                            }
                            ramping = target;
                            ramp_percentage = percentage;
                            prop_assert_eq!(
                                result
                                    .deployment
                                    .routing_config
                                    .ramping_version
                                    .as_ref()
                                    .map(|version| version.build_id.0.as_str()),
                                ramping.as_deref()
                            );
                            prop_assert_eq!(
                                result.deployment.routing_config.ramping_version_percentage,
                                ramp_percentage
                            );
                            prop_assert_eq!(result.deployment.routing_config.revision_number, revision);
                        }
                    }
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 3: version create/describe/delete match a
        // reference model, including parent-must-exist, duplicate ALREADY_EXISTS, the delete
        // preconditions, and delete-missing-target as a success no-op.
        #[test]
        fn property_version_crud_and_deletion_precondition_correctness(
            ops in proptest::collection::vec(arb_version_crud_op(), 1..80),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let parent = model_deployment_name(0);
                registry
                    .create_deployment(create_cmd(namespace_id, &parent, "deployment-request"))
                    .await
                    .map_err(|error| {
                        TestCaseError::fail(format!("failed to seed parent deployment: {error:?}"))
                    })?;
                let mut model = BTreeMap::<String, ModelVersion>::new();

                for op in ops {
                    match op {
                        VersionCrudOp::Create {
                            deployment_index,
                            build_index,
                            request_index,
                        } => {
                            let deployment_name = model_deployment_name(deployment_index);
                            let build_id = model_build_id(build_index);
                            let request_id = model_request_id(request_index);
                            let result = registry
                                .create_version(create_version_cmd(
                                    namespace_id,
                                    &deployment_name,
                                    &build_id,
                                    &request_id,
                                ))
                                .await;

                            if deployment_index != 0 {
                                let error = result.unwrap_err();
                                prop_assert_eq!(registry_error_kind(&error), RegistryErrorKind::NotFound);
                            } else {
                                match model.get_mut(&build_id) {
                                    Some(existing)
                                        if !request_id.is_empty()
                                            && existing.create_request_ids.contains(&request_id) =>
                                    {
                                        result.map_err(|error| {
                                            TestCaseError::fail(format!(
                                                "idempotent version create failed: {error:?}"
                                            ))
                                        })?;
                                    }
                                    Some(_) => {
                                        let error = result.unwrap_err();
                                        prop_assert_eq!(
                                            registry_error_kind(&error),
                                            RegistryErrorKind::AlreadyExists
                                        );
                                    }
                                    None => {
                                        result.map_err(|error| {
                                            TestCaseError::fail(format!(
                                                "initial version create failed: {error:?}"
                                            ))
                                        })?;
                                        model.insert(
                                            build_id,
                                            ModelVersion {
                                                create_request_ids: request_id_set(&request_id),
                                            },
                                        );
                                    }
                                }
                            }
                        }
                        VersionCrudOp::Describe {
                            deployment_index,
                            build_index,
                            report_stats,
                        } => {
                            let deployment_name = model_deployment_name(deployment_index);
                            let build_id = model_build_id(build_index);
                            let result = registry
                                .describe_version(describe_version_cmd(
                                    namespace_id,
                                    &deployment_name,
                                    Some(&build_id),
                                    "",
                                    report_stats,
                                ))
                                .await;
                            if deployment_index == 0 && model.contains_key(&build_id) {
                                let described = result.map_err(|error| {
                                    TestCaseError::fail(format!(
                                        "describe existing version failed: {error:?}"
                                    ))
                                })?;
                                prop_assert_eq!(described.build_id, BuildId(build_id));
                            } else {
                                let error = result.unwrap_err();
                                prop_assert_eq!(registry_error_kind(&error), RegistryErrorKind::NotFound);
                            }
                        }
                        VersionCrudOp::Delete {
                            deployment_index,
                            build_index,
                            precondition,
                        } => {
                            let deployment_name = model_deployment_name(deployment_index);
                            let build_id = model_build_id(build_index);
                            if deployment_index == 0 && model.contains_key(&build_id) {
                                prepare_version_delete_precondition(
                                    &store,
                                    namespace_id,
                                    &deployment_name,
                                    &build_id,
                                    precondition,
                                )
                                .await;
                            }
                            let result = registry
                                .delete_version(delete_version_cmd(
                                    namespace_id,
                                    &deployment_name,
                                    Some(&build_id),
                                    "",
                                    false,
                                ))
                                .await;
                            if deployment_index == 0 && model.contains_key(&build_id) {
                                if precondition == VersionDeletePrecondition::None {
                                    result.map_err(|error| {
                                        TestCaseError::fail(format!(
                                            "delete existing version failed: {error:?}"
                                        ))
                                    })?;
                                    model.remove(&build_id);
                                } else {
                                    let error = result.unwrap_err();
                                    prop_assert_eq!(
                                        registry_error_kind(&error),
                                        RegistryErrorKind::FailedPrecondition
                                    );
                                }
                            } else {
                                result.map_err(|error| {
                                    TestCaseError::fail(format!(
                                        "delete missing version should no-op, got {error:?}"
                                    ))
                                })?;
                            }
                        }
                    }

                    let deployment = registry
                        .describe_deployment(deployment_key(namespace_id, &parent))
                        .await
                        .map_err(|error| {
                            TestCaseError::fail(format!("parent deployment missing: {error:?}"))
                        })?;
                    let actual: BTreeSet<_> = deployment
                        .versions
                        .iter()
                        .map(|version| version.build_id.0.clone())
                        .collect();
                    let expected: BTreeSet<_> = model.keys().cloned().collect();
                    prop_assert_eq!(actual, expected);
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 4: legacy `.`/`:` version strings round-trip
        // to the same version; empty/`__unversioned__` resolve to nil; delimiter-less
        // strings are INVALID_ARGUMENT.
        #[test]
        fn property_deprecated_version_string_round_trip(
            deployment in "[a-z][a-z0-9_-]{0,12}",
            build in "[a-z][a-z0-9_-]{0,12}",
        ) {
            let deployment = DeploymentName(deployment);
            let build = BuildId(build);
            let dot = format!("{}.{}", deployment.0, build.0);
            let colon = format!("{}:{}", deployment.0, build.0);
            let expected = WorkerDeploymentVersionKey {
                deployment_name: deployment.clone(),
                build_id: build.clone(),
            };

            prop_assert_eq!(
                parse_legacy_version_string(&format_legacy_version_string(&deployment, &build))?,
                Some(expected.clone())
            );
            prop_assert_eq!(parse_legacy_version_string(&dot)?, Some(expected.clone()));
            prop_assert_eq!(parse_legacy_version_string(&colon)?, Some(expected));
            prop_assert_eq!(parse_legacy_version_string("")?, None);
            prop_assert_eq!(parse_legacy_version_string(UNVERSIONED_VERSION_SENTINEL)?, None);

            let malformed = format!("{}{}", deployment.0, build.0);
            prop_assume!(malformed != UNVERSIONED_VERSION_SENTINEL);
            prop_assert!(matches!(
                parse_legacy_version_string(&malformed),
                Err(RegistryError::InvalidArgument(_))
            ));
        }

        // Feature: worker-deployments, Property 2: paging with the returned token yields
        // each deployment exactly once with no gaps/dupes, and out-of-range page_size is
        // clamped rather than rejected.
        #[test]
        fn property_deployment_list_pagination_round_trip(
            name_indices in proptest::collection::vec(0u8..40, 0..30),
            page_size in -20i32..140i32,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, _) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let expected_names: BTreeSet<_> = name_indices
                    .into_iter()
                    .map(model_deployment_name)
                    .collect();

                for name in &expected_names {
                    registry
                        .create_deployment(create_cmd(
                            namespace_id,
                            name,
                            &format!("request-{name}"),
                        ))
                        .await
                        .map_err(|error| {
                            TestCaseError::fail(format!(
                                "failed to seed deployment {name:?}: {error:?}"
                            ))
                        })?;
                }

                let mut next_page_token = String::new();
                let mut actual_names = Vec::new();
                let mut page_count = 0usize;
                loop {
                    let page = registry
                        .list_deployments(list_cmd(
                            namespace_id,
                            page_size,
                            next_page_token.clone(),
                        ))
                        .await
                        .map_err(|error| {
                            TestCaseError::fail(format!(
                                "list deployment page failed for token {next_page_token:?}: {error:?}"
                            ))
                        })?;
                    actual_names.extend(
                        page.deployments
                            .into_iter()
                            .map(|deployment| deployment.name.0),
                    );
                    page_count += 1;
                    prop_assert!(
                        page_count <= expected_names.len() + 1,
                        "pagination did not terminate"
                    );
                    if page.next_page_token.is_empty() {
                        break;
                    }
                    next_page_token = page.next_page_token;
                }

                let actual_name_set: BTreeSet<_> = actual_names.iter().cloned().collect();
                prop_assert_eq!(actual_names.len(), actual_name_set.len());
                prop_assert_eq!(&actual_name_set, &expected_names);
                let mut sorted_actual_names = actual_names.clone();
                sorted_actual_names.sort();
                prop_assert_eq!(actual_names, sorted_actual_names);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: worker-deployments, Property 1: deployment create/describe/delete match a
        // reference model, including request_id idempotency, ALREADY_EXISTS, the
        // delete-with-versions precondition, and delete-missing-target as a success no-op.
        #[test]
        fn property_deployment_crud_correctness(
            ops in proptest::collection::vec(arb_deployment_crud_op(), 1..80),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let (registry, store) = registry_with_store();
                let namespace_id = NamespaceId::new();
                let mut model = BTreeMap::<String, ModelDeployment>::new();
                let mut seen_names = BTreeSet::<String>::new();

                for op in ops {
                    match op {
                        DeploymentCrudOp::Create {
                            name_index,
                            request_index,
                        } => {
                            let name = model_deployment_name(name_index);
                            let request_id = model_request_id(request_index);
                            seen_names.insert(name.clone());
                            let result = registry
                                .create_deployment(create_cmd(namespace_id, &name, &request_id))
                                .await;

                            match model.get_mut(&name) {
                                Some(existing)
                                    if !request_id.is_empty()
                                        && existing.create_request_ids.contains(&request_id) =>
                                {
                                    let created = result.map_err(|error| {
                                        TestCaseError::fail(format!(
                                            "idempotent create for {name:?} failed: {error:?}"
                                        ))
                                    })?;
                                    prop_assert_eq!(created.name, DeploymentName(name));
                                }
                                Some(_) => {
                                    let error = result.unwrap_err();
                                    prop_assert_eq!(
                                        registry_error_kind(&error),
                                        RegistryErrorKind::AlreadyExists
                                    );
                                }
                                None => {
                                    let created = result.map_err(|error| {
                                        TestCaseError::fail(format!(
                                            "initial create for {name:?} failed: {error:?}"
                                        ))
                                    })?;
                                    prop_assert_eq!(created.name, DeploymentName(name.clone()));
                                    let create_request_ids = request_id_set(&request_id);
                                    model.insert(
                                        name,
                                        ModelDeployment {
                                            create_request_ids,
                                            build_ids: BTreeSet::new(),
                                        },
                                    );
                                }
                            }
                        }
                        DeploymentCrudOp::Describe { name_index } => {
                            let name = model_deployment_name(name_index);
                            seen_names.insert(name.clone());
                            let result = registry
                                .describe_deployment(deployment_key(namespace_id, &name))
                                .await;
                            if model.contains_key(&name) {
                                let described = result.map_err(|error| {
                                    TestCaseError::fail(format!(
                                        "describe existing deployment {name:?} failed: {error:?}"
                                    ))
                                })?;
                                prop_assert_eq!(described.name, DeploymentName(name));
                            } else {
                                let error = result.unwrap_err();
                                prop_assert_eq!(
                                    registry_error_kind(&error),
                                    RegistryErrorKind::NotFound
                                );
                            }
                        }
                        DeploymentCrudOp::Delete {
                            name_index,
                            token_mode,
                        } => {
                            let name = model_deployment_name(name_index);
                            seen_names.insert(name.clone());
                            let conflict_token = current_delete_token(
                                &registry,
                                namespace_id,
                                &name,
                                token_mode,
                            )
                            .await;
                            let result = registry
                                .delete_deployment(delete_cmd(namespace_id, &name, conflict_token))
                                .await;

                            match model.get(&name) {
                                None => {
                                    result.map_err(|error| {
                                        TestCaseError::fail(format!(
                                            "delete missing deployment {name:?} failed: {error:?}"
                                        ))
                                    })?;
                                }
                                Some(_) if matches!(token_mode, DeleteTokenMode::Stale) => {
                                    let error = result.unwrap_err();
                                    prop_assert_eq!(
                                        registry_error_kind(&error),
                                        RegistryErrorKind::FailedPrecondition
                                    );
                                }
                                Some(existing) if !existing.build_ids.is_empty() => {
                                    let error = result.unwrap_err();
                                    prop_assert_eq!(
                                        registry_error_kind(&error),
                                        RegistryErrorKind::FailedPrecondition
                                    );
                                }
                                Some(_) => {
                                    result.map_err(|error| {
                                        TestCaseError::fail(format!(
                                            "delete empty deployment {name:?} failed: {error:?}"
                                        ))
                                    })?;
                                    model.remove(&name);
                                }
                            }
                        }
                        DeploymentCrudOp::InjectVersion {
                            name_index,
                            build_index,
                        } => {
                            let name = model_deployment_name(name_index);
                            let build_id = model_build_id(build_index);
                            seen_names.insert(name.clone());
                            if let Some(existing) = model.get_mut(&name) {
                                inject_model_version(&store, namespace_id, &name, &build_id).await;
                                existing.build_ids.insert(build_id);
                            }
                        }
                    }

                    assert_deployment_model_matches_registry(
                        &registry,
                        namespace_id,
                        &model,
                        &seen_names,
                    )
                    .await?;
                }

                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    fn stored_version(build_id: &str) -> StoredVersion {
        StoredVersion {
            build_id: BuildId(build_id.to_string()),
            status: WorkerDeploymentVersionStatus::Created,
            create_time: OffsetDateTime::UNIX_EPOCH,
            routing_changed_time: None,
            current_since_time: None,
            ramping_since_time: None,
            first_activation_time: None,
            last_current_time: None,
            last_deactivation_time: None,
            ramp_percentage: 0.0,
            drainage_info: None,
            metadata: VersionMetadata::default(),
            compute_config: ComputeConfig::default(),
            last_modifier_identity: "operator-a".to_string(),
            polled_task_queues: BTreeSet::new(),
            create_request_ids: BTreeSet::new(),
            compute_config_request_ids: BTreeSet::new(),
        }
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn conformance_worker_deployment_policy_reads_live_overrides() {
        crate::conformance::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        overrides.reset();
        overrides
            .set("matching.maxVersionsInDeployment", OverrideValue::Int(1))
            .unwrap();
        overrides
            .set(
                "matching.maxTaskQueuesInDeploymentVersion",
                OverrideValue::Int(2),
            )
            .unwrap();
        overrides
            .set(
                "matching.PollerHistoryTTL",
                OverrideValue::Duration(StdDuration::from_millis(500)),
            )
            .unwrap();
        overrides
            .set(
                "matching.wv.VersionDrainageStatusVisibilityGracePeriod",
                OverrideValue::Duration(StdDuration::from_secs(3)),
            )
            .unwrap();
        overrides
            .set(
                "matching.wv.VersionDrainageStatusRefreshInterval",
                OverrideValue::Duration(StdDuration::from_secs(4)),
            )
            .unwrap();
        overrides
            .set(
                "history.versionMembershipCacheTTL",
                OverrideValue::Duration(StdDuration::from_secs(5)),
            )
            .unwrap();
        overrides
            .set(
                "history.enableVersionReactivationSignals",
                OverrideValue::Bool(false),
            )
            .unwrap();

        assert_eq!(max_versions_per_deployment(), 1);
        assert_eq!(max_task_queue_families_per_version(), 2);
        assert_eq!(active_poller_window(), Duration::milliseconds(500));
        assert_eq!(drainage_visibility_grace_period(), Duration::seconds(3));
        assert_eq!(drainage_refresh_interval(), Duration::seconds(4));
        assert_eq!(version_membership_cache_ttl(), Duration::seconds(5));
        assert!(!version_reactivation_enabled());
        overrides.reset();
        assert!(version_reactivation_enabled());
    }

    #[tokio::test]
    async fn create_describe_and_idempotent_retry_project_stored_deployment() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();

        let created = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        assert_eq!(created.name, DeploymentName("deployment-a".to_string()));
        assert_eq!(created.create_time, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(created.last_modifier_identity, "operator-a");
        assert_eq!(
            created.routing_config_update_state,
            RoutingConfigUpdateState::Completed
        );

        let described = registry
            .describe_deployment(deployment_key(namespace_id, "deployment-a"))
            .await
            .unwrap();
        assert_eq!(described, created);

        let retried = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        assert_eq!(retried, created);

        let duplicate = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-b"))
            .await
            .unwrap_err();
        assert_eq!(duplicate, RegistryError::AlreadyExists);
    }

    #[tokio::test]
    async fn delete_missing_is_noop_and_existing_without_versions_removes_record() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();

        registry
            .delete_deployment(delete_cmd(namespace_id, "missing", None))
            .await
            .unwrap();

        let created = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .delete_deployment(delete_cmd(
                namespace_id,
                "deployment-a",
                Some(created.conflict_token),
            ))
            .await
            .unwrap();

        let described = registry
            .describe_deployment(deployment_key(namespace_id, "deployment-a"))
            .await
            .unwrap_err();
        assert_eq!(described, RegistryError::NotFound);
    }

    #[tokio::test]
    async fn delete_rejects_versions_and_stale_conflict_tokens_without_mutation() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        let created = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();

        let stale_token = ConflictToken::from_generation(created.conflict_token.generation() + 10);
        let stale = registry
            .delete_deployment(delete_cmd(namespace_id, "deployment-a", Some(stale_token)))
            .await
            .unwrap_err();
        assert!(matches!(stale, RegistryError::FailedPrecondition(_)));

        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        record
            .versions
            .insert(BuildId("build-a".to_string()), stored_version("build-a"));
        store.put_deployment(record, Some(expected)).await.unwrap();

        let rejected = registry
            .delete_deployment(delete_cmd(namespace_id, "deployment-a", None))
            .await
            .unwrap_err();
        assert!(matches!(rejected, RegistryError::FailedPrecondition(_)));
        assert!(store.load_deployment(&key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn list_deployments_pages_by_name_and_clamps_out_of_range_sizes() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        for name in ["deployment-b", "deployment-a", "deployment-c"] {
            registry
                .create_deployment(create_cmd(namespace_id, name, &format!("request-{name}")))
                .await
                .unwrap();
        }

        let first = registry
            .list_deployments(list_cmd(namespace_id, 1, String::new()))
            .await
            .unwrap();
        assert_eq!(first.deployments.len(), 1);
        assert_eq!(
            first.deployments[0].name,
            DeploymentName("deployment-a".to_string())
        );
        assert!(!first.next_page_token.is_empty());

        let second = registry
            .list_deployments(list_cmd(namespace_id, 1, first.next_page_token))
            .await
            .unwrap();
        assert_eq!(second.deployments.len(), 1);
        assert_eq!(
            second.deployments[0].name,
            DeploymentName("deployment-b".to_string())
        );

        let all = registry
            .list_deployments(list_cmd(namespace_id, -1, String::new()))
            .await
            .unwrap();
        let names: Vec<_> = all
            .deployments
            .into_iter()
            .map(|deployment| deployment.name.0)
            .collect();
        assert_eq!(names, ["deployment-a", "deployment-b", "deployment-c"]);
        assert!(all.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn create_describe_and_idempotent_retry_project_version() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();

        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();

        let duplicate = registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-b",
            ))
            .await
            .unwrap_err();
        assert_eq!(duplicate, RegistryError::AlreadyExists);

        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        record
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap()
            .polled_task_queues
            .insert(VersionTaskQueue {
                name: "queue-a".to_string(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
        store.put_deployment(record, Some(expected)).await.unwrap();

        let hidden_stats = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(
            hidden_stats.record.status,
            WorkerDeploymentVersionStatus::Created
        );
        assert_eq!(hidden_stats.record.last_modifier_identity, "operator-a");
        assert_eq!(hidden_stats.task_queues[0].poller_count, None);

        let visible_stats = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "ignored-by-legacy-version",
                None,
                "deployment-a:build-a",
                true,
            ))
            .await
            .unwrap();
        assert_eq!(visible_stats.build_id, BuildId("build-a".to_string()));
        assert_eq!(visible_stats.task_queues[0].poller_count, Some(0));
    }

    #[tokio::test]
    async fn create_version_rejects_missing_parent_empty_keys_and_max_versions() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();

        let missing_parent = registry
            .create_version(create_version_cmd(
                namespace_id,
                "missing",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap_err();
        assert_eq!(missing_parent, RegistryError::NotFound);

        let empty_build = registry
            .create_version(create_version_cmd(
                namespace_id,
                "missing",
                "",
                "version-request-a",
            ))
            .await
            .unwrap_err();
        assert!(matches!(empty_build, RegistryError::InvalidArgument(_)));

        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        for idx in 0..MAX_VERSIONS_PER_DEPLOYMENT {
            let build_id = format!("build-{idx}");
            let mut version = stored_version(&build_id);
            version.status = WorkerDeploymentVersionStatus::Draining;
            version.drainage_info = Some(DrainageInfo {
                status: VersionDrainageStatus::Draining,
                last_changed_time: OffsetDateTime::UNIX_EPOCH,
                last_checked_time: OffsetDateTime::UNIX_EPOCH,
            });
            record.versions.insert(BuildId(build_id), version);
        }
        store.put_deployment(record, Some(expected)).await.unwrap();

        let exhausted = registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-extra",
                "version-request-extra",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            exhausted,
            RegistryError::RegistrationLimitReached(
                "cannot add version deployment-a.build-extra since maximum number of versions (100) have been registered in the deployment".to_string()
            )
        );
    }

    #[tokio::test]
    async fn poll_registration_at_family_capacity_accepts_only_an_existing_name_and_type() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .register_polled_deployment(register_polled_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "queue-0",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();

        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        let version = record
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap();
        for index in 1..MAX_TASK_QUEUE_FAMILIES_PER_VERSION {
            version.polled_task_queues.insert(VersionTaskQueue {
                name: format!("queue-{index}"),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
        }
        store.put_deployment(record, Some(expected)).await.unwrap();

        let full = store.load_deployment(&key).await.unwrap().unwrap();
        registry
            .register_polled_deployment(register_polled_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "queue-0",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();
        for (name, kind) in [
            ("queue-0", DeploymentTaskQueueType::Activity),
            ("queue-over-limit", DeploymentTaskQueueType::Workflow),
        ] {
            let exhausted = registry
                .register_polled_deployment(register_polled_cmd(
                    namespace_id,
                    "deployment-a",
                    "build-a",
                    name,
                    kind,
                ))
                .await
                .unwrap_err();
            assert_eq!(
                exhausted,
                RegistryError::RegistrationLimitReached(format!(
                    "cannot add task queue {name} since maximum number of task queues (100) have been registered in deployment"
                ))
            );
        }
        assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), full);
    }

    #[tokio::test]
    async fn pinned_membership_caches_negative_results_until_ttl_expiry() {
        let store = Arc::new(InMemoryStore::default());
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let repository: Arc<dyn WorkerDeploymentRepository> = store.clone();
        let run_repository: Arc<dyn RunRepository> = store;
        let registry = DeploymentRegistry::with_clock_and_repositories(
            repository,
            run_repository,
            WorkerRegistry::default(),
            clock.clone(),
        );
        let namespace_id = NamespaceId::new();

        let missing = registry
            .validate_pinned_workflow_version_with_ttl(
                namespace_id,
                "queue-a",
                "deployment-a",
                "build-a",
                Duration::seconds(1),
            )
            .await
            .unwrap_err();
        assert_eq!(
            missing,
            RegistryError::FailedPrecondition(
                "Pinned version 'deployment-a:build-a' is not present in task queue 'queue-a' of type 'Workflow'"
                    .to_string()
            )
        );

        registry
            .register_polled_deployment(register_polled_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "/_sys/queue-a/3",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();
        assert!(
            registry
                .validate_pinned_workflow_version_with_ttl(
                    namespace_id,
                    "queue-a",
                    "deployment-a",
                    "build-a",
                    Duration::seconds(1),
                )
                .await
                .is_err(),
            "a worker poll does not invalidate v1.32.0's negative membership cache"
        );

        clock.advance(Duration::seconds(1));
        registry
            .validate_pinned_workflow_version_with_ttl(
                namespace_id,
                "queue-a",
                "deployment-a",
                "build-a",
                Duration::seconds(1),
            )
            .await
            .expect("the durable membership is observed at the TTL boundary");
    }

    #[derive(Default)]
    struct ReactivationStore {
        inner: Arc<InMemoryStore>,
        reads: AtomicUsize,
        counted_keys: AtomicUsize,
        documents: AtomicUsize,
        listings: AtomicUsize,
        allow_writes: bool,
        pause_listing: AtomicBool,
        fail_listing: AtomicBool,
        pause_before_read: AtomicBool,
        pause_next_read: AtomicBool,
        fail_next_read: AtomicBool,
        captured: Notify,
        resume: Notify,
        writes: AtomicUsize,
        writing: Notify,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl WorkerDeploymentRepository for ReactivationStore {
        async fn load_deployment(
            &self,
            key: &DeploymentKey,
        ) -> anyhow::Result<Option<StoredWorkerDeployment>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if self.pause_before_read.swap(false, Ordering::Relaxed) {
                self.captured.notify_one();
                self.resume.notified().await;
            }
            let snapshot = self.inner.load_deployment(key).await?;
            self.documents
                .fetch_add(usize::from(snapshot.is_some()), Ordering::Relaxed);
            if self.pause_next_read.swap(false, Ordering::Relaxed) {
                self.captured.notify_one();
                self.resume.notified().await;
            }
            if self.fail_next_read.swap(false, Ordering::Relaxed) {
                return backend_fault(StoreFault::TimeoutBeforeApply);
            }
            Ok(snapshot)
        }

        async fn put_deployment(
            &self,
            record: StoredWorkerDeployment,
            expected: Option<ConflictToken>,
        ) -> anyhow::Result<DeploymentCasResult> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            if !self.allow_writes {
                self.writing.notify_one();
                self.release.notified().await;
            }
            self.inner.put_deployment(record, expected).await
        }

        async fn delete_deployment(
            &self,
            key: &DeploymentKey,
            expected: ConflictToken,
        ) -> anyhow::Result<DeploymentCasResult> {
            self.inner.delete_deployment(key, expected).await
        }

        async fn count_deployments(
            &self,
            namespace_id: NamespaceId,
            limit: usize,
        ) -> anyhow::Result<usize> {
            let count = self.inner.count_deployments(namespace_id, limit).await?;
            self.counted_keys.fetch_add(count, Ordering::Relaxed);
            Ok(count)
        }

        async fn list_deployments(
            &self,
            namespace_id: NamespaceId,
            after: Option<&DeploymentName>,
            limit: usize,
        ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
            let records = self
                .inner
                .list_deployments(namespace_id, after, limit)
                .await?;
            self.documents.fetch_add(records.len(), Ordering::Relaxed);
            Ok(records)
        }

        async fn list_all_for_namespace(
            &self,
            namespace_id: NamespaceId,
        ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
            self.listings.fetch_add(1, Ordering::Relaxed);
            let records = self.inner.list_all_for_namespace(namespace_id).await?;
            self.documents.fetch_add(records.len(), Ordering::Relaxed);
            if self.pause_listing.swap(false, Ordering::Relaxed) {
                self.captured.notify_one();
                self.resume.notified().await;
            }
            if self.fail_listing.load(Ordering::Relaxed) {
                anyhow::bail!("routing listing failed");
            }
            Ok(records)
        }
    }

    async fn reactivation_fixture(
        namespace: NamespaceId,
    ) -> (
        DeploymentRegistry,
        Arc<ReactivationStore>,
        Arc<AdjustableClock>,
        RuntimeShutdownHandle,
    ) {
        let store = Arc::new(ReactivationStore::default());
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let shutdown = RuntimeShutdownHandle::new();
        let registry =
            DeploymentRegistry::with_clock(store.clone(), WorkerRegistry::default(), clock.clone())
                .with_shutdown(shutdown.clone());
        let setup = registry_for_store_at(store.inner.clone(), registry.now());
        for queue in ["q", "other"] {
            setup
                .register_polled_deployment(register_polled_cmd(
                    namespace,
                    "d",
                    "b",
                    queue,
                    DeploymentTaskQueueType::Workflow,
                ))
                .await
                .unwrap();
        }
        (registry, store, clock, shutdown)
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_stalled_version_reactivation() {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        registry.spawn_reactivation(
            namespace,
            "d".into(),
            "b".into(),
            VersionReactivation::Unchecked,
        );
        store.writing.notified().await;
        assert_eq!(shutdown.remaining_tasks(), 1);
        let start = tokio::time::Instant::now();
        shutdown.begin_shutdown();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(shutdown.remaining_tasks(), 0);
        assert!(start.elapsed() < StdDuration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_start_burst_shares_one_reactivation_across_queues() {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        let setup = registry_for_store_at(store.inner.clone(), registry.now());
        setup
            .apply_version_drainage(
                namespace,
                DeploymentName("d".into()),
                BuildId("b".into()),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        let mut starts = JoinSet::new();
        for i in 0..64 {
            let registry = registry.clone();
            starts.spawn(async move {
                let queue = if i % 2 == 0 { "q" } else { "other" };
                let admitted = registry
                    .validate_pinned_workflow_version(namespace, queue, "d", "b")
                    .await
                    .unwrap();
                assert!(matches!(admitted, VersionReactivation::Observed(_)));
                registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
            });
        }
        while let Some(result) = starts.join_next().await {
            result.unwrap();
        }
        store.writing.notified().await;
        assert_eq!(shutdown.remaining_tasks(), 1);
        store.release.notify_one();
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        for queue in ["q", "other"] {
            assert_eq!(
                registry
                    .validate_pinned_workflow_version(namespace, queue, "d", "b")
                    .await
                    .unwrap(),
                VersionReactivation::Skip
            );
            // A start admitted before the shared write can commit after it.
            registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        }
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            store.reads.load(Ordering::Relaxed),
            3,
            "two queue observations and one conditional write"
        );
        assert_eq!(store.writes.load(Ordering::Relaxed), 1);
        assert_eq!(
            store
                .inner
                .load_deployment(&deployment_key(namespace, "d"))
                .await
                .unwrap()
                .unwrap()
                .versions[&BuildId("b".into())]
                .status,
            WorkerDeploymentVersionStatus::Draining
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reactivation_timeout_leaves_the_same_observation_eligible_for_retry() {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        shutdown.close_registration();
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        store.writing.notified().await;
        tokio::time::advance(StdDuration::from_secs(30)).await;
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        store.release.notify_one();
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(store.reads.load(Ordering::Relaxed), 3);
        assert_eq!(store.writes.load(Ordering::Relaxed), 2);
        assert_eq!(
            registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap(),
            VersionReactivation::Skip
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reactivation_rechecks_a_newer_drain_during_a_priority_only_attempt() {
        let namespace = NamespaceId::new();
        let (registry, store, clock, shutdown) = reactivation_fixture(namespace).await;
        let setup = registry_for_store_at(store.inner.clone(), registry.now());
        setup
            .reactivate_pinned_version_with_policy(namespace, "d", "b", true)
            .await
            .unwrap();
        clock.advance(DRAINAGE_VISIBILITY_GRACE_PERIOD + Duration::seconds(1));
        let key = deployment_key(namespace, "d");
        let build = BuildId("b".into());
        let before = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(
            before.versions[&build].status,
            WorkerDeploymentVersionStatus::Draining
        );

        store.pause_next_read.store(true, Ordering::Relaxed);
        registry.spawn_reactivation(
            namespace,
            "d".into(),
            "b".into(),
            VersionReactivation::Unchecked,
        );
        store.captured.notified().await;
        registry_for_store_at(store.inner.clone(), registry.now())
            .apply_version_drainage(
                namespace,
                key.deployment_name.clone(),
                build.clone(),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        assert_eq!(shutdown.remaining_tasks(), 1);
        store.release.notify_one();
        store.resume.notify_one();
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();

        let after = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(
            after.versions[&build].status,
            WorkerDeploymentVersionStatus::Draining
        );
        assert_eq!(
            after.conflict_token.generation(),
            before.conflict_token.generation() + 2
        );
        assert_eq!(store.reads.load(Ordering::Relaxed), 3);
        assert_eq!(store.writes.load(Ordering::Relaxed), 1);
        assert_eq!(
            registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap(),
            VersionReactivation::Skip
        );
    }

    fn fill_pending_membership_slots(
        registry: &DeploymentRegistry,
        namespace: NamespaceId,
    ) -> VersionKey {
        let key = VersionKey {
            namespace_id: namespace,
            deployment_name: "d".into(),
            build_id: "b".into(),
        };
        {
            let mut cache = registry.membership_cache.lock().unwrap();
            for i in 0..VERSION_MEMBERSHIP_CACHE_MAX_SIZE {
                let lookup = cache.observe(
                    &key,
                    &format!("pending-{i}"),
                    registry.now(),
                    version_membership_cache_ttl(),
                );
                assert!(matches!(lookup, MembershipLookup::Read(_)));
            }
        }
        key
    }

    fn detach_pending_queue(registry: &DeploymentRegistry, namespace_id: NamespaceId) {
        let key = VersionKey {
            namespace_id,
            deployment_name: "d".into(),
            build_id: "b".into(),
        };
        let mut cache = registry.membership_cache.lock().unwrap();
        assert!(!cache.versions[&key].queues["q"].result.initialized());
        cache.remove_queue(&key, "q");
    }

    #[tokio::test(start_paused = true)]
    async fn reactivation_uses_the_admitted_generation_when_a_replacement_read_finishes_first() {
        assert_reactivation_after_replacement(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn uncached_start_reactivates_its_own_generation_after_a_newer_cache_entry() {
        assert_reactivation_after_replacement(true).await;
    }

    async fn assert_reactivation_after_replacement(all_pending: bool) {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        let setup = registry_for_store_at(store.inner.clone(), registry.now());
        let key = deployment_key(namespace, "d");
        let build = BuildId("b".into());
        setup
            .apply_version_drainage(
                namespace,
                key.deployment_name.clone(),
                build.clone(),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        let before = store.inner.load_deployment(&key).await.unwrap().unwrap();
        let full = all_pending.then(|| fill_pending_membership_slots(&registry, namespace));
        store.pause_before_read.store(true, Ordering::Relaxed);
        let observer = registry.clone();
        let first = tokio::spawn(async move {
            observer
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
        });
        store.captured.notified().await;
        if let Some(version) = &full {
            let mut cache = registry.membership_cache.lock().unwrap();
            assert_eq!(cache.entries, VERSION_MEMBERSHIP_CACHE_MAX_SIZE);
            assert!(!cache.versions[version].queues.contains_key("q"));
            cache.remove_queue(version, "pending-0");
        } else {
            detach_pending_queue(&registry, namespace);
        }
        let second = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert_eq!(
            second,
            VersionReactivation::Observed(before.conflict_token.generation())
        );
        store.release.notify_one();
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), second);
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        let moved = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(
            moved.versions[&build].status,
            WorkerDeploymentVersionStatus::Draining
        );
        setup
            .apply_version_drainage(
                namespace,
                key.deployment_name.clone(),
                build.clone(),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        assert_eq!(
            registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap(),
            VersionReactivation::Skip
        );
        store.resume.notify_one();
        let first = first.await.unwrap().unwrap();
        assert_eq!(
            first,
            VersionReactivation::Observed(before.conflict_token.generation() + 2)
        );
        store.release.notify_one();
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), first);
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        let after = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(
            after.versions[&build].status,
            WorkerDeploymentVersionStatus::Draining
        );
        assert_eq!(
            after.conflict_token.generation(),
            before.conflict_token.generation() + 3
        );
        assert_eq!(store.writes.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn pinned_membership_keeps_a_pending_read_under_cache_pressure() {
        let namespace = NamespaceId::new();
        let (registry, store, clock, _) = reactivation_fixture(namespace).await;
        store.pause_before_read.store(true, Ordering::Relaxed);
        let observer = registry.clone();
        let first = tokio::spawn(async move {
            observer
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
        });
        store.captured.notified().await;
        clock.advance(version_membership_cache_ttl());
        for i in 0..VERSION_MEMBERSHIP_CACHE_MAX_SIZE {
            assert!(
                !registry
                    .version_has_workflow_task_queue(namespace, "q", "d", &format!("bad-{i}"))
                    .await
                    .unwrap()
            );
        }
        let mut second =
            Box::pin(registry.validate_pinned_workflow_version(namespace, "q", "d", "b"));
        std::future::poll_fn(|cx| {
            assert!(second.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        store.resume.notify_one();
        assert_eq!(first.await.unwrap().unwrap(), second.await.unwrap());
        assert_eq!(
            store.reads.load(Ordering::Relaxed),
            VERSION_MEMBERSHIP_CACHE_MAX_SIZE + 1
        );
    }

    #[tokio::test]
    async fn pinned_membership_cancellation_releases_only_the_last_pending_reader() {
        let namespace = NamespaceId::new();
        let (registry, store, _, _) = reactivation_fixture(namespace).await;
        for keep_waiter in [false, true] {
            store.pause_before_read.store(true, Ordering::Relaxed);
            let mut first =
                Box::pin(registry.validate_pinned_workflow_version(namespace, "q", "d", "b"));
            let mut second =
                Box::pin(registry.validate_pinned_workflow_version(namespace, "q", "d", "b"));
            std::future::poll_fn(|cx| {
                assert!(first.as_mut().poll(cx).is_pending());
                assert!(second.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(first);
            assert_eq!(registry.membership_cache.lock().unwrap().entries, 1);
            if keep_waiter {
                assert!(matches!(
                    second.await.unwrap(),
                    VersionReactivation::Observed(_)
                ));
                assert_eq!(
                    registry.membership_cache.lock().unwrap().expirations.len(),
                    1
                );
            } else {
                drop(second);
                assert_eq!(registry.membership_cache.lock().unwrap().entries, 0);
            }
        }
    }

    #[tokio::test]
    async fn pinned_membership_reads_without_caching_when_every_slot_is_pending() {
        let namespace = NamespaceId::new();
        let (registry, store, _, _) = reactivation_fixture(namespace).await;
        let key = fill_pending_membership_slots(&registry, namespace);
        for _ in 0..2 {
            let admitted = registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap();
            assert!(matches!(admitted, VersionReactivation::Observed(_)));
        }
        let cache = registry.membership_cache.lock().unwrap();
        assert_eq!(cache.entries, VERSION_MEMBERSHIP_CACHE_MAX_SIZE);
        assert_eq!(
            cache.versions[&key].queues.len(),
            VERSION_MEMBERSHIP_CACHE_MAX_SIZE
        );
        assert!(cache.expirations.is_empty());
        assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn pinned_membership_late_failure_preserves_the_replacement() {
        let namespace = NamespaceId::new();
        let (registry, store, _, _) = reactivation_fixture(namespace).await;
        store.pause_next_read.store(true, Ordering::Relaxed);
        let observer = registry.clone();
        let first = tokio::spawn(async move {
            observer
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
        });
        store.captured.notified().await;
        detach_pending_queue(&registry, namespace);
        let replacement = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        store.fail_next_read.store(true, Ordering::Relaxed);
        store.resume.notify_one();
        assert!(first.await.unwrap().is_err());
        assert_eq!(
            registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap(),
            replacement
        );
        assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn reactivation_checks_again_for_an_unchecked_waiter() {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        let setup = registry_for_store_at(store.inner.clone(), registry.now());
        setup
            .reactivate_pinned_version_with_policy(namespace, "d", "b", true)
            .await
            .unwrap();
        store.pause_next_read.store(true, Ordering::Relaxed);
        registry.spawn_reactivation(
            namespace,
            "d".into(),
            "b".into(),
            VersionReactivation::Unchecked,
        );
        store.captured.notified().await;
        let key = deployment_key(namespace, "d");
        let build = BuildId("b".into());
        setup
            .apply_version_drainage(
                namespace,
                key.deployment_name.clone(),
                build.clone(),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        registry.spawn_reactivation(
            namespace,
            "d".into(),
            "b".into(),
            VersionReactivation::Unchecked,
        );
        assert_eq!(shutdown.remaining_tasks(), 1);
        store.release.notify_one();
        store.resume.notify_one();
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        let after = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(
            after.versions[&build].status,
            WorkerDeploymentVersionStatus::Draining
        );
        assert_eq!(store.reads.load(Ordering::Relaxed), 2);
        assert_eq!(store.writes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_membership_skips_a_snapshot_covered_while_the_reply_is_pending() {
        let namespace = NamespaceId::new();
        let (registry, store, _, shutdown) = reactivation_fixture(namespace).await;
        store.pause_next_read.store(true, Ordering::Relaxed);
        let observer = registry.clone();
        let read = tokio::spawn(async move {
            observer
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
        });
        store.captured.notified().await;
        registry.spawn_reactivation(
            namespace,
            "d".into(),
            "b".into(),
            VersionReactivation::Unchecked,
        );
        store.writing.notified().await;
        store.release.notify_one();
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        store.resume.notify_one();
        assert_eq!(read.await.unwrap().unwrap(), VersionReactivation::Skip);
        assert_eq!(store.reads.load(Ordering::Relaxed), 2);
        assert_eq!(store.writes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn pinned_membership_shares_one_slow_failure_then_retries_on_new_admission() {
        let namespace = NamespaceId::new();
        let (registry, store, _, _) = reactivation_fixture(namespace).await;
        store.pause_next_read.store(true, Ordering::Relaxed);
        store.fail_next_read.store(true, Ordering::Relaxed);
        let mut starts: Vec<_> = (0..8)
            .map(|_| Box::pin(registry.validate_pinned_workflow_version(namespace, "q", "d", "b")))
            .collect();
        std::future::poll_fn(|cx| {
            for start in &mut starts {
                assert!(start.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        store.captured.notified().await;
        assert_eq!(store.reads.load(Ordering::Relaxed), 1);
        store.resume.notify_one();
        for start in starts {
            assert_eq!(
                start.await,
                Err(RegistryError::StoreUnavailable(
                    "registry storage operation failed: error communicating with database: \
                     store operation timed out"
                        .into()
                ))
            );
        }
        assert_eq!(store.reads.load(Ordering::Relaxed), 1);
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_membership_evicts_expired_queues_first_and_preserves_the_writer() {
        let namespace = NamespaceId::new();
        let (registry, store, clock, shutdown) = reactivation_fixture(namespace).await;
        let admitted = registry
            .validate_pinned_workflow_version(namespace, "q", "d", "b")
            .await
            .unwrap();
        assert!(matches!(admitted, VersionReactivation::Observed(_)));
        registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        store.writing.notified().await;
        assert!(
            !registry
                .version_has_workflow_task_queue(namespace, "q", "d", "missing")
                .await
                .unwrap()
        );
        clock.advance(version_membership_cache_ttl());
        for i in 0..10_000 {
            assert!(
                !registry
                    .version_has_workflow_task_queue(namespace, "q", "d", &format!("bad-{i}"))
                    .await
                    .unwrap()
            );
        }
        {
            let cache = registry.membership_cache.lock().unwrap();
            assert_eq!(cache.expirations.len(), 10_000);
            assert_eq!(
                cache
                    .versions
                    .values()
                    .map(|version| version.queues.len())
                    .sum::<usize>(),
                10_000
            );
            assert_eq!(cache.versions.len(), 10_000);
            assert_eq!(cache.in_flight.len(), 1);
            assert!(cache.versions.keys().all(|key| key.build_id != "missing"));
            assert!(
                cache
                    .expirations
                    .iter()
                    .all(|(expiry, _, _)| *expiry > registry.now())
            );
        }
        clock.advance(Duration::milliseconds(1));
        for queue in ["q", "other"] {
            let admitted = registry
                .validate_pinned_workflow_version(namespace, queue, "d", "b")
                .await
                .unwrap();
            assert!(matches!(admitted, VersionReactivation::Observed(_)));
            registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
        }
        assert_eq!(shutdown.remaining_tasks(), 1);
        store.release.notify_one();
        shutdown.close_registration();
        shutdown
            .wait(Instant::now() + StdDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(store.writes.load(Ordering::Relaxed), 1);
        let cache = registry.membership_cache.lock().unwrap();
        assert_eq!(cache.expirations.len(), 10_000);
        assert_eq!(cache.versions.len(), 9_999);
        assert!(cache.in_flight.is_empty());
    }

    #[tokio::test]
    async fn reactivation_defaults_on_and_follows_a_second_drain_without_delay() {
        let namespace = NamespaceId::new();
        let (registry, store, clock, shutdown) = reactivation_fixture(namespace).await;
        shutdown.close_registration();
        let key = deployment_key(namespace, "d");
        let build = BuildId("b".into());
        for status in [
            WorkerDeploymentVersionStatus::Inactive,
            WorkerDeploymentVersionStatus::Drained,
        ] {
            let mut record = store.inner.load_deployment(&key).await.unwrap().unwrap();
            let expected = record.conflict_token;
            record.versions.get_mut(&build).unwrap().status = status;
            store
                .inner
                .put_deployment(record, Some(expected))
                .await
                .unwrap();
            let before = store.reads.load(Ordering::Relaxed);
            let admitted = registry
                .validate_pinned_workflow_version(namespace, "q", "d", "b")
                .await
                .unwrap();
            assert!(matches!(admitted, VersionReactivation::Observed(_)));
            assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
            store.release.notify_one();
            registry.spawn_reactivation(namespace, "d".into(), "b".into(), admitted);
            shutdown
                .wait(Instant::now() + StdDuration::from_secs(1))
                .await
                .unwrap();
            let draining = store.inner.load_deployment(&key).await.unwrap().unwrap();
            assert_eq!(
                draining.versions[&build].status,
                WorkerDeploymentVersionStatus::Draining
            );
            assert_eq!(
                registry
                    .validate_pinned_workflow_version(namespace, "q", "d", "b")
                    .await
                    .unwrap(),
                VersionReactivation::Skip
            );
            let other = registry_for_store_at(store.inner.clone(), registry.now());
            assert_eq!(
                other
                    .validate_pinned_workflow_version(namespace, "q", "d", "b")
                    .await
                    .unwrap(),
                VersionReactivation::Skip
            );
            clock.advance(version_membership_cache_ttl());
        }
    }

    #[tokio::test]
    async fn concurrent_pinned_reactivation_commits_once_per_drain() {
        let store = Arc::new(InMemoryStore::default());
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let repository: Arc<dyn WorkerDeploymentRepository> = store.clone();
        let run_repository: Arc<dyn RunRepository> = store.clone();
        let registry = DeploymentRegistry::with_clock_and_repositories(
            repository,
            run_repository,
            WorkerRegistry::default(),
            clock,
        );
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "deployment-a");
        registry
            .register_polled_deployment(register_polled_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "queue-a",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();
        let before = store
            .load_deployment(&key)
            .await
            .unwrap()
            .unwrap()
            .conflict_token
            .generation();

        let mut calls = JoinSet::new();
        for _ in 0..16 {
            let registry = registry.clone();
            calls.spawn(async move {
                registry
                    .reactivate_pinned_version_with_policy(
                        namespace_id,
                        "deployment-a",
                        "build-a",
                        true,
                    )
                    .await
            });
        }
        while let Some(result) = calls.join_next().await {
            result.unwrap().unwrap();
        }

        let after = store.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(after.conflict_token.generation(), before + 1);
        assert_eq!(
            after
                .versions
                .get(&BuildId("build-a".to_string()))
                .unwrap()
                .status,
            WorkerDeploymentVersionStatus::Draining
        );
    }

    #[tokio::test]
    async fn version_limit_recovery_atomically_replaces_the_oldest_eligible_version() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        for index in 0..MAX_VERSIONS_PER_DEPLOYMENT {
            let build_id = format!("build-{index}");
            let mut version = stored_version(&build_id);
            version.create_time =
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(i64::try_from(index).unwrap());
            record.versions.insert(BuildId(build_id), version);
        }
        store.put_deployment(record, Some(expected)).await.unwrap();

        registry
            .register_polled_deployment(register_polled_cmd(
                namespace_id,
                "deployment-a",
                "build-new",
                "queue-a",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();
        let after = store.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(after.versions.len(), MAX_VERSIONS_PER_DEPLOYMENT);
        assert!(!after.versions.contains_key(&BuildId("build-0".to_string())));
        assert!(
            after
                .versions
                .contains_key(&BuildId("build-new".to_string()))
        );
        assert_eq!(after.last_modifier_identity, "operator-a");
    }

    #[tokio::test]
    async fn delete_version_noops_missing_and_removes_inactive_existing_version() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();

        registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "missing",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                None,
                UNVERSIONED_VERSION_SENTINEL,
                false,
            ))
            .await
            .unwrap();

        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();
        registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();

        let described = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap_err();
        assert_eq!(described, RegistryError::NotFound);
    }

    #[tokio::test]
    async fn delete_version_enforces_routing_drainage_and_poller_preconditions() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-current", "build-draining", "build-active"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("request-{build_id}"),
                ))
                .await
                .unwrap();
        }

        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        record.routing_config.current_version = Some(WorkerDeploymentVersionKey {
            deployment_name: DeploymentName("deployment-a".to_string()),
            build_id: BuildId("build-current".to_string()),
        });
        record
            .versions
            .get_mut(&BuildId("build-draining".to_string()))
            .unwrap()
            .drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Draining,
            last_changed_time: OffsetDateTime::UNIX_EPOCH,
            last_checked_time: OffsetDateTime::UNIX_EPOCH,
        });
        store.put_deployment(record, Some(expected)).await.unwrap();
        add_polled_task_queue(
            &store,
            namespace_id,
            "deployment-a",
            "build-active",
            "queue-a",
        )
        .await;

        let current = registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-current"),
                "",
                false,
            ))
            .await
            .unwrap_err();
        assert!(matches!(current, RegistryError::FailedPrecondition(_)));

        let draining = registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-draining"),
                "",
                false,
            ))
            .await
            .unwrap_err();
        assert!(matches!(draining, RegistryError::FailedPrecondition(_)));

        registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-draining"),
                "",
                true,
            ))
            .await
            .unwrap();

        registry.worker_registry().register(
            WorkerVersionQueue {
                namespace_id,
                task_queue: TaskQueueName("queue-a".to_string()),
                task_class: WorkerTaskClass::Workflow,
                deployment: DeploymentId("deployment-a".to_string()),
                build_id: RuntimeBuildId("build-active".to_string()),
            },
            WorkerIdentity("worker-a".to_string()),
            OffsetDateTime::UNIX_EPOCH,
        );
        let active = registry
            .delete_version(delete_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-active"),
                "",
                false,
            ))
            .await
            .unwrap_err();
        assert!(matches!(active, RegistryError::FailedPrecondition(_)));
    }

    #[tokio::test]
    async fn a_nexus_poller_holds_its_version_until_its_poll_is_old() {
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let registry = DeploymentRegistry::with_clock(
            Arc::new(InMemoryStore::default()),
            WorkerRegistry::default(),
            clock.clone(),
        );
        let ns = NamespaceId::new();
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: ns,
                deployment_name: DeploymentName("d".into()),
                build_id: BuildId("b".into()),
                task_queue: "q".into(),
                task_queue_type: DeploymentTaskQueueType::Nexus,
                identity: "worker".into(),
            })
            .await
            .unwrap();
        registry.worker_registry().register(
            WorkerVersionQueue {
                namespace_id: ns,
                task_queue: TaskQueueName("q".into()),
                task_class: WorkerTaskClass::Nexus,
                deployment: DeploymentId("d".into()),
                build_id: RuntimeBuildId("b".into()),
            },
            WorkerIdentity("worker".into()),
            clock.now(),
        );
        let delete = || registry.delete_version(delete_version_cmd(ns, "d", Some("b"), "", false));

        clock.advance(ACTIVE_POLLER_WINDOW);
        let refused = delete().await.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "worker deployment precondition failed: version 'd:b' cannot be deleted since it has active \
             pollers"
        );
        clock.advance(Duration::NANOSECOND);
        delete().await.unwrap();
        let key = deployment_key(ns, "d");
        let stored = registry.repository.load_deployment(&key).await.unwrap();
        assert!(stored.unwrap().versions.is_empty());
    }

    #[tokio::test]
    async fn a_ramp_move_and_unversioned_promotion_each_advance_routing_once() {
        let store = Arc::new(InMemoryStore::default());
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let registry =
            DeploymentRegistry::with_clock(store, WorkerRegistry::default(), clock.clone());
        let ns = NamespaceId::new();
        let mut current = set_current_cmd(ns, "d", Some("C"), None);
        current.allow_no_pollers = true;
        registry.set_current_version(current).await.unwrap();
        let mut ramp = set_ramping_cmd(ns, "d", Some("R"), 10.0, None);
        ramp.allow_no_pollers = true;
        let first = registry.set_ramping_version(ramp.clone()).await.unwrap();

        clock.advance(Duration::seconds(1));
        ramp.ramping_percentage = 20.0;
        let adjusted = registry.set_ramping_version(ramp.clone()).await.unwrap();
        let config = &adjusted.deployment.routing_config;
        assert_eq!(config.revision_number, 3);
        assert_eq!(
            config.ramping_version_changed_time,
            first.deployment.routing_config.ramping_version_changed_time
        );
        assert_eq!(
            config.ramping_version_percentage_changed_time,
            Some(clock.now())
        );

        clock.advance(Duration::seconds(1));
        ramp.build_id = None;
        let moved = registry.set_ramping_version(ramp).await.unwrap();
        let config = &moved.deployment.routing_config;
        assert!(config.ramping_to_unversioned);
        assert_eq!(config.revision_number, 4);
        assert_eq!(config.current_version_revision_number, 1);
        assert_eq!(config.ramping_version_revision_number, 4);
        assert_eq!(config.ramping_version_changed_time, Some(clock.now()));
        assert_eq!(
            config.ramping_version_percentage_changed_time,
            Some(clock.now())
        );

        clock.advance(Duration::seconds(1));
        let promoted = registry
            .set_current_version(set_current_cmd(ns, "d", None, None))
            .await
            .unwrap();
        let config = &promoted.deployment.routing_config;
        assert_eq!(config.revision_number, 5);
        assert_eq!(config.current_version_revision_number, 5);
        assert_eq!(config.ramping_version_revision_number, 5);
        assert_eq!(config.current_version, None);
        assert!(!config.ramping_to_unversioned);
        assert_eq!(config.ramping_version_percentage, 0.0);
        assert_eq!(config.current_version_changed_time, Some(clock.now()));
        assert_eq!(config.ramping_version_changed_time, Some(clock.now()));
        assert_eq!(
            config.ramping_version_percentage_changed_time,
            Some(clock.now())
        );

        clock.advance(Duration::seconds(1));
        let repeat = registry
            .set_current_version(set_current_cmd(ns, "d", None, Some(moved.conflict_token)))
            .await
            .unwrap();
        assert_eq!(repeat.deployment, promoted.deployment);
        let unset = registry
            .set_ramping_version(set_ramping_cmd(
                ns,
                "d",
                None,
                0.0,
                Some(moved.conflict_token),
            ))
            .await
            .unwrap();
        assert_eq!(unset.deployment, promoted.deployment);
        let mut stale = set_current_cmd(ns, "d", None, Some(moved.conflict_token));
        stale.identity = "other".into();
        assert!(matches!(
            registry.set_current_version(stale).await,
            Err(RegistryError::FailedPrecondition(_))
        ));
    }

    #[tokio::test]
    async fn set_current_updates_routing_status_revision_and_unsets_matching_ramp() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("request-{build_id}"),
                ))
                .await
                .unwrap();
        }

        let ramping = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                25.0,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(ramping.previous_ramping_version, None);
        assert_eq!(ramping.previous_ramping_percentage, 0.0);
        assert_eq!(
            ramping.deployment.routing_config.ramping_version.as_ref(),
            Some(&WorkerDeploymentVersionKey {
                deployment_name: DeploymentName("deployment-a".to_string()),
                build_id: BuildId("build-b".to_string()),
            })
        );

        let current = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                Some(ramping.conflict_token),
            ))
            .await
            .unwrap();
        assert_eq!(current.previous_current_version, None);
        assert_eq!(
            current.previous_ramping_version,
            Some(BuildId("build-b".to_string()))
        );
        assert_eq!(current.deployment.routing_config.ramping_version, None);
        assert_eq!(
            current.deployment.routing_config.ramping_version_percentage,
            0.0
        );
        assert_eq!(current.deployment.routing_config.revision_number, 2);

        let promoted = current
            .deployment
            .versions
            .iter()
            .find(|version| version.build_id == BuildId("build-b".to_string()))
            .unwrap();
        assert_eq!(
            promoted.record.status,
            WorkerDeploymentVersionStatus::Current
        );
        assert_eq!(
            promoted.record.current_since_time,
            Some(OffsetDateTime::UNIX_EPOCH)
        );
        assert_eq!(promoted.record.ramping_since_time, None);

        let unset = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                None,
                Some(current.conflict_token),
            ))
            .await
            .unwrap();
        assert_eq!(
            unset.previous_current_version,
            Some(BuildId("build-b".to_string()))
        );
        assert_eq!(unset.deployment.routing_config.current_version, None);
        let drained = unset
            .deployment
            .versions
            .iter()
            .find(|version| version.build_id == BuildId("build-b".to_string()))
            .unwrap();
        // A version demoted out of Current is Draining immediately; the
        // Draining→Drained transition is delayed (entity-workflow drainage check /
        // sync-drainage signal), not synchronous at the routing change.
        assert_eq!(
            drained.record.status,
            WorkerDeploymentVersionStatus::Draining
        );
        assert_eq!(
            drained.record.drainage_info.as_ref().unwrap().status,
            VersionDrainageStatus::Draining
        );
    }

    #[tokio::test]
    async fn set_ramping_validates_percentage_current_conflict_and_missing_versions() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("request-{build_id}"),
                ))
                .await
                .unwrap();
        }

        let invalid_percentage = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                101.0,
                None,
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            invalid_percentage,
            RegistryError::InvalidArgument(_)
        ));

        let missing = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("missing"),
                10.0,
                None,
            ))
            .await
            .unwrap_err();
        assert_eq!(
            missing,
            RegistryError::NotFoundMessage(
                "build ID 'missing' not found in Worker Deployment 'deployment-a'".into()
            )
        );

        let current = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                None,
            ))
            .await
            .unwrap();
        let same_as_current = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                10.0,
                Some(current.conflict_token),
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            same_as_current,
            RegistryError::FailedPrecondition(_)
        ));

        let stale_token = ConflictToken::from_generation(current.conflict_token.generation() + 10);
        let stale = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                10.0,
                Some(stale_token),
            ))
            .await
            .unwrap_err();
        assert!(matches!(stale, RegistryError::FailedPrecondition(_)));

        let ramping = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                10.0,
                Some(current.conflict_token),
            ))
            .await
            .unwrap();
        assert_eq!(ramping.previous_ramping_version, None);
        assert_eq!(ramping.previous_ramping_percentage, 0.0);
        assert_eq!(
            ramping
                .deployment
                .routing_config
                .current_version_revision_number,
            1
        );
        assert_eq!(
            ramping
                .deployment
                .routing_config
                .ramping_version_revision_number,
            2
        );
        assert_eq!(
            ramping.deployment.routing_config.ramping_version_percentage,
            10.0
        );
        let version = ramping
            .deployment
            .versions
            .iter()
            .find(|version| version.build_id == BuildId("build-b".to_string()))
            .unwrap();
        assert_eq!(
            version.record.status,
            WorkerDeploymentVersionStatus::Ramping
        );
        assert_eq!(version.record.ramp_percentage, 10.0);

        let unversioned_ramp = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                None,
                5.0,
                Some(ramping.conflict_token),
            ))
            .await
            .unwrap();
        assert_eq!(
            unversioned_ramp.previous_ramping_version,
            Some(BuildId("build-b".to_string()))
        );
        assert_eq!(unversioned_ramp.previous_ramping_percentage, 10.0);
        assert_eq!(
            unversioned_ramp.deployment.routing_config.ramping_version,
            None
        );
        assert_eq!(
            unversioned_ramp
                .deployment
                .routing_config
                .ramping_version_percentage,
            5.0
        );
    }

    #[tokio::test]
    async fn allow_no_pollers_controls_unknown_current_and_ramping_versions() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();

        let rejected_current = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-auto-current"),
                None,
            ))
            .await
            .unwrap_err();
        assert_eq!(
            rejected_current,
            RegistryError::NotFoundMessage(
                "build ID 'build-auto-current' not found in Worker Deployment 'deployment-a'"
                    .into()
            )
        );

        let mut current_cmd = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-auto-current"),
            None,
        );
        current_cmd.allow_no_pollers = true;
        let current = registry.set_current_version(current_cmd).await.unwrap();
        assert!(current.deployment.versions.iter().any(|version| {
            version.build_id == BuildId("build-auto-current".to_string())
                && version.record.status == WorkerDeploymentVersionStatus::Current
        }));

        let rejected_ramping = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-auto-ramping"),
                10.0,
                Some(current.conflict_token),
            ))
            .await
            .unwrap_err();
        assert_eq!(
            rejected_ramping,
            RegistryError::NotFoundMessage(
                "build ID 'build-auto-ramping' not found in Worker Deployment 'deployment-a'"
                    .into()
            )
        );

        let mut ramping_cmd = set_ramping_cmd(
            namespace_id,
            "deployment-a",
            Some("build-auto-ramping"),
            10.0,
            Some(current.conflict_token),
        );
        ramping_cmd.allow_no_pollers = true;
        let ramping = registry.set_ramping_version(ramping_cmd).await.unwrap();
        assert!(ramping.deployment.versions.iter().any(|version| {
            version.build_id == BuildId("build-auto-ramping".to_string())
                && version.record.status == WorkerDeploymentVersionStatus::Ramping
        }));
    }

    #[tokio::test]
    async fn missing_task_queue_guard_uses_durable_task_queue_pressure() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b", "build-c"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("request-{build_id}"),
                ))
                .await
                .unwrap();
        }
        add_polled_task_queue(&store, namespace_id, "deployment-a", "build-a", "queue-a").await;
        add_polled_task_queue(&store, namespace_id, "deployment-a", "build-a", "queue-b").await;
        add_polled_task_queue(&store, namespace_id, "deployment-a", "build-b", "queue-a").await;
        add_polled_task_queue(&store, namespace_id, "deployment-a", "build-c", "queue-a").await;
        add_polled_task_queue(&store, namespace_id, "deployment-a", "build-c", "queue-b").await;

        let current = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                None,
            ))
            .await
            .unwrap();
        seed_open_pinned_workflow(
            &store,
            namespace_id,
            "deployment-a",
            "build-a",
            "queue-b",
            "pressure-workflow",
        )
        .await;

        let mut guarded_current = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-b"),
            Some(current.conflict_token),
        );
        guarded_current.ignore_missing_task_queues = false;
        let missing_current = registry
            .set_current_version(guarded_current)
            .await
            .unwrap_err();
        assert_eq!(
            missing_current,
            RegistryError::FailedPrecondition(
                "proposed current version 'deployment-a:build-b' is missing active task queues from the current version; these would become unversioned if it is set as the current version".to_string()
            )
        );

        let mut bypass_current = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-b"),
            Some(current.conflict_token),
        );
        bypass_current.ignore_missing_task_queues = true;
        let current_b = registry.set_current_version(bypass_current).await.unwrap();

        let mut guarded_ramping = set_ramping_cmd(
            namespace_id,
            "deployment-a",
            Some("build-c"),
            20.0,
            Some(current_b.conflict_token),
        );
        guarded_ramping.ignore_missing_task_queues = false;
        let ramping = registry.set_ramping_version(guarded_ramping).await.unwrap();
        assert_eq!(
            ramping.deployment.routing_config.ramping_version_percentage,
            20.0
        );
    }

    #[tokio::test]
    async fn set_manager_sets_unsets_self_and_returns_previous_manager() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        let created = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();

        let set = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                Some(created.conflict_token),
                "operator-a",
            ))
            .await
            .unwrap();
        assert_eq!(set.previous_manager_identity, None);
        assert_eq!(
            set.deployment.manager_identity.as_deref(),
            Some("manager-a")
        );
        assert_ne!(set.conflict_token, created.conflict_token);

        let self_manager = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::SelfIdentity),
                Some(set.conflict_token),
                "operator-b",
            ))
            .await
            .unwrap();
        assert_eq!(
            self_manager.previous_manager_identity.as_deref(),
            Some("manager-a")
        );
        assert_eq!(
            self_manager.deployment.manager_identity.as_deref(),
            Some("operator-b")
        );

        let unset = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::ManagerIdentity(String::new())),
                Some(self_manager.conflict_token),
                "operator-c",
            ))
            .await
            .unwrap();
        assert_eq!(
            unset.previous_manager_identity.as_deref(),
            Some("operator-b")
        );
        assert_eq!(unset.deployment.manager_identity, None);
        assert_eq!(unset.deployment.last_modifier_identity, "operator-c");
    }

    #[tokio::test]
    async fn set_manager_rejects_empty_identity_unset_oneof_and_stale_token() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        let created = registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();

        let empty_identity = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::SelfIdentity),
                None,
                "",
            ))
            .await
            .unwrap_err();
        assert!(matches!(empty_identity, RegistryError::InvalidArgument(_)));

        let unset_oneof = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                None,
                None,
                "operator-a",
            ))
            .await
            .unwrap_err();
        assert!(matches!(unset_oneof, RegistryError::InvalidArgument(_)));

        let stale = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                Some(ConflictToken::from_generation(
                    created.conflict_token.generation() + 10,
                )),
                "operator-a",
            ))
            .await
            .unwrap_err();
        assert!(matches!(stale, RegistryError::FailedPrecondition(_)));
    }

    #[tokio::test]
    async fn modifier_only_writes_require_the_deployment_manager() {
        let (registry, store) = registry_with_store();
        let ns = NamespaceId::new();
        let key = deployment_key(ns, "d");
        let mut current = set_current_cmd(ns, "d", Some("C"), None);
        current.allow_no_pollers = true;
        registry.set_current_version(current.clone()).await.unwrap();
        let mut ramp = set_ramping_cmd(ns, "d", Some("R"), 10.0, None);
        ramp.allow_no_pollers = true;
        registry.set_ramping_version(ramp.clone()).await.unwrap();
        let manager = registry
            .set_manager(set_manager_cmd(
                ns,
                "d",
                Some(NewManagerIdentity::ManagerIdentity("manager".into())),
                None,
                "operator-a",
            ))
            .await
            .unwrap();
        let before = store.load_deployment(&key).await.unwrap().unwrap();
        let token = manager.conflict_token;
        current.conflict_token = Some(token);
        ramp.conflict_token = Some(token);
        assert_eq!(
            registry
                .set_current_version(current.clone())
                .await
                .unwrap()
                .conflict_token,
            token
        );
        assert_eq!(
            registry
                .set_ramping_version(ramp.clone())
                .await
                .unwrap()
                .conflict_token,
            token
        );

        current.identity = "operator-b".into();
        ramp.identity = "operator-b".into();
        let mismatch = RegistryError::FailedPrecondition(
            "ManagerIdentity 'manager' is set and does not match user identity 'operator-b'; \
             to proceed, set your own identity as the ManagerIdentity, remove the \
             ManagerIdentity, or wait for the other client to do so"
                .into(),
        );
        assert_eq!(
            registry.set_current_version(current).await.unwrap_err(),
            mismatch
        );
        assert_eq!(
            registry.set_ramping_version(ramp).await.unwrap_err(),
            mismatch
        );
        assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), before);
    }

    #[tokio::test]
    async fn manager_identity_gates_current_ramping_and_delete_version_only() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b", "build-c"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("request-{build_id}"),
                ))
                .await
                .unwrap();
        }
        let manager = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::ManagerIdentity("manager-a".to_string())),
                None,
                "operator-a",
            ))
            .await
            .unwrap();

        let mut current_bad = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-a"),
            Some(manager.conflict_token),
        );
        current_bad.identity = "operator-b".to_string();
        assert!(matches!(
            registry.set_current_version(current_bad).await.unwrap_err(),
            RegistryError::FailedPrecondition(_)
        ));

        let mut current_good = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-a"),
            Some(manager.conflict_token),
        );
        current_good.identity = "manager-a".to_string();
        let current = registry.set_current_version(current_good).await.unwrap();

        let mut ramping_bad = set_ramping_cmd(
            namespace_id,
            "deployment-a",
            Some("build-b"),
            10.0,
            Some(current.conflict_token),
        );
        ramping_bad.identity = "operator-b".to_string();
        assert!(matches!(
            registry.set_ramping_version(ramping_bad).await.unwrap_err(),
            RegistryError::FailedPrecondition(_)
        ));

        let mut ramping_good = set_ramping_cmd(
            namespace_id,
            "deployment-a",
            Some("build-b"),
            10.0,
            Some(current.conflict_token),
        );
        ramping_good.identity = "manager-a".to_string();
        let ramping = registry.set_ramping_version(ramping_good).await.unwrap();

        let delete_bad = delete_version_cmd_with_auth(
            namespace_id,
            "deployment-a",
            Some("build-c"),
            Some(ramping.conflict_token),
            "operator-b",
        );
        assert!(matches!(
            registry.delete_version(delete_bad).await.unwrap_err(),
            RegistryError::FailedPrecondition(_)
        ));

        let delete_good = delete_version_cmd_with_auth(
            namespace_id,
            "deployment-a",
            Some("build-c"),
            Some(ramping.conflict_token),
            "manager-a",
        );
        registry.delete_version(delete_good).await.unwrap();
    }

    #[tokio::test]
    async fn routing_records_even_an_empty_modifier_identity() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(CreateDeployment {
                namespace_id,
                deployment_name: DeploymentName("deployment-a".to_string()),
                request_id: "request-a".to_string(),
                identity: "creator".to_string(),
            })
            .await
            .unwrap();

        let mut create_version =
            create_version_cmd(namespace_id, "deployment-a", "build-a", "version-request-a");
        create_version.identity = "version-creator".to_string();
        registry.create_version(create_version).await.unwrap();
        let deployment = registry
            .describe_deployment(deployment_key(namespace_id, "deployment-a"))
            .await
            .unwrap();
        assert_eq!(deployment.last_modifier_identity, "creator");
        let version = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(version.record.last_modifier_identity, "version-creator");

        let mut empty_identity_current = set_current_cmd(
            namespace_id,
            "deployment-a",
            Some("build-a"),
            Some(deployment.conflict_token),
        );
        empty_identity_current.identity = String::new();
        let current = registry
            .set_current_version(empty_identity_current)
            .await
            .unwrap();
        assert_eq!(current.deployment.last_modifier_identity, "");

        let mut operator_current = set_current_cmd(
            namespace_id,
            "deployment-a",
            None,
            Some(current.conflict_token),
        );
        operator_current.identity = "router".to_string();
        let unset = registry
            .set_current_version(operator_current)
            .await
            .unwrap();
        assert_eq!(unset.deployment.last_modifier_identity, "router");

        let mut metadata = metadata_cmd(namespace_id, "deployment-a", Some("build-a"), "");
        metadata.identity = "metadata-writer".to_string();
        metadata
            .upsert_entries
            .insert("key".to_string(), Payload::new("value"));
        registry.update_version_metadata(metadata).await.unwrap();
        let version = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(version.record.last_modifier_identity, "metadata-writer");

        let manager = registry
            .set_manager(set_manager_cmd(
                namespace_id,
                "deployment-a",
                Some(NewManagerIdentity::SelfIdentity),
                None,
                "manager-a",
            ))
            .await
            .unwrap();
        assert_eq!(
            manager.deployment.manager_identity.as_deref(),
            Some("manager-a")
        );
        assert_eq!(manager.deployment.last_modifier_identity, "manager-a");
    }

    #[tokio::test]
    async fn drainage_due_times_use_initial_visibility_grace_then_refresh_interval() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();
        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let version = record
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap();
        version.status = WorkerDeploymentVersionStatus::Draining;
        version.drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Draining,
            last_changed_time: OffsetDateTime::UNIX_EPOCH,
            last_checked_time: OffsetDateTime::UNIX_EPOCH,
        });

        assert!(
            due_drainage_build_ids(
                &record,
                OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD
                    - Duration::nanoseconds(1),
                DRAINAGE_VISIBILITY_GRACE_PERIOD,
                DRAINAGE_REFRESH_INTERVAL,
            )
            .is_empty()
        );
        assert_eq!(
            due_drainage_build_ids(
                &record,
                OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD,
                DRAINAGE_VISIBILITY_GRACE_PERIOD,
                DRAINAGE_REFRESH_INTERVAL,
            ),
            BTreeSet::from([BuildId("build-a".to_string())])
        );

        let later_check_time = OffsetDateTime::UNIX_EPOCH + Duration::minutes(1);
        record
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap()
            .drainage_info
            .as_mut()
            .unwrap()
            .last_checked_time = later_check_time;
        assert!(
            due_drainage_build_ids(
                &record,
                later_check_time + DRAINAGE_REFRESH_INTERVAL - Duration::nanoseconds(1),
                DRAINAGE_VISIBILITY_GRACE_PERIOD,
                DRAINAGE_REFRESH_INTERVAL,
            )
            .is_empty()
        );
        assert_eq!(
            due_drainage_build_ids(
                &record,
                later_check_time + DRAINAGE_REFRESH_INTERVAL,
                DRAINAGE_VISIBILITY_GRACE_PERIOD,
                DRAINAGE_REFRESH_INTERVAL,
            ),
            BTreeSet::from([BuildId("build-a".to_string())])
        );
    }

    #[tokio::test]
    async fn describe_lazily_refreshes_drainage_once_visibility_grace_is_due() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();
        let key = deployment_key(namespace_id, "deployment-a");
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let expected = record.conflict_token;
        let version = record
            .versions
            .get_mut(&BuildId("build-a".to_string()))
            .unwrap();
        version.status = WorkerDeploymentVersionStatus::Draining;
        version.drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Draining,
            last_changed_time: OffsetDateTime::UNIX_EPOCH,
            last_checked_time: OffsetDateTime::UNIX_EPOCH,
        });
        store.put_deployment(record, Some(expected)).await.unwrap();

        let before_due = registry_for_store_at(
            store.clone(),
            OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD
                - Duration::nanoseconds(1),
        )
        .describe_deployment(key.clone())
        .await
        .unwrap();
        assert_eq!(
            before_due.versions[0].record.status,
            WorkerDeploymentVersionStatus::Draining
        );

        let due = registry_for_store_at(
            store,
            OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD,
        )
        .describe_deployment(key)
        .await
        .unwrap();
        assert_eq!(
            due.versions[0].record.status,
            WorkerDeploymentVersionStatus::Drained
        );
        assert_eq!(
            due.versions[0]
                .record
                .drainage_info
                .as_ref()
                .unwrap()
                .last_checked_time,
            OffsetDateTime::UNIX_EPOCH + DRAINAGE_VISIBILITY_GRACE_PERIOD
        );
    }

    #[tokio::test]
    async fn drainage_lifecycle_tracks_open_pinned_workflows_and_refreshes_to_drained() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("version-request-{build_id}"),
                ))
                .await
                .unwrap();
        }
        registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                None,
            ))
            .await
            .unwrap();
        let run_key = seed_open_pinned_workflow(
            &store,
            namespace_id,
            "deployment-a",
            "build-a",
            "workflow-tq",
            "workflow-a",
        )
        .await;

        let promoted = registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                None,
            ))
            .await
            .unwrap();
        let draining = promoted
            .deployment
            .versions
            .iter()
            .find(|version| version.build_id == BuildId("build-a".to_string()))
            .unwrap();
        assert_eq!(
            draining.record.status,
            WorkerDeploymentVersionStatus::Draining
        );
        let drainage_info = draining.record.drainage_info.as_ref().unwrap();
        assert_eq!(drainage_info.status, VersionDrainageStatus::Draining);
        assert_eq!(drainage_info.last_changed_time, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(drainage_info.last_checked_time, OffsetDateTime::UNIX_EPOCH);

        close_workflow(&store, run_key, "terminate-a").await;
        let refreshed = registry
            .refresh_version_drainage(
                namespace_id,
                DeploymentName("deployment-a".to_string()),
                BuildId("build-a".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(
            refreshed.record.status,
            WorkerDeploymentVersionStatus::Drained
        );
        let drainage_info = refreshed.record.drainage_info.as_ref().unwrap();
        assert_eq!(drainage_info.status, VersionDrainageStatus::Drained);
        assert_eq!(drainage_info.last_changed_time, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(drainage_info.last_checked_time, OffsetDateTime::UNIX_EPOCH);
    }

    #[tokio::test]
    async fn drainage_info_is_cleared_when_version_becomes_current_or_ramping_again() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        for build_id in ["build-a", "build-b"] {
            registry
                .create_version(create_version_cmd(
                    namespace_id,
                    "deployment-a",
                    build_id,
                    &format!("version-request-{build_id}"),
                ))
                .await
                .unwrap();
        }
        registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                None,
            ))
            .await
            .unwrap();
        seed_open_pinned_workflow(
            &store,
            namespace_id,
            "deployment-a",
            "build-a",
            "workflow-tq",
            "workflow-a",
        )
        .await;
        registry
            .set_current_version(set_current_cmd(
                namespace_id,
                "deployment-a",
                Some("build-b"),
                None,
            ))
            .await
            .unwrap();

        let ramping = registry
            .set_ramping_version(set_ramping_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                10.0,
                None,
            ))
            .await
            .unwrap();
        let reactivated = ramping
            .deployment
            .versions
            .iter()
            .find(|version| version.build_id == BuildId("build-a".to_string()))
            .unwrap();
        assert_eq!(
            reactivated.record.status,
            WorkerDeploymentVersionStatus::Ramping
        );
        assert!(reactivated.record.drainage_info.is_none());
    }

    #[tokio::test]
    async fn update_compute_config_applies_masks_removals_and_idempotency() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();

        let mut add =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-a");
        add.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-lambda", "rate-based"),
                update_mask: vec!["ignored_for_new_group".to_string()],
            },
        );
        assert!(matches!(
            registry.update_compute_config(add).await.unwrap_err(),
            RegistryError::InvalidArgument(_)
        ));

        let mut add =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-a");
        add.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-lambda", "rate-based"),
                update_mask: vec!["provider.type".to_string()],
            },
        );
        registry.update_compute_config(add.clone()).await.unwrap();

        let mut no_op =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-b");
        no_op.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-ecs", "no-sync"),
                update_mask: Vec::new(),
            },
        );
        registry.update_compute_config(no_op).await.unwrap();
        let unchanged = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(
            unchanged
                .record
                .compute_config
                .scaling_groups
                .get("primary")
                .unwrap()
                .provider
                .as_ref()
                .unwrap()
                .provider_type,
            "aws-lambda"
        );

        let mut masked =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-c");
        masked.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-ecs", "no-sync"),
                update_mask: vec![
                    "provider.type".to_string(),
                    "scaler".to_string(),
                    "task_queue_types".to_string(),
                ],
            },
        );
        registry.update_compute_config(masked).await.unwrap();
        let updated = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        let group = updated
            .record
            .compute_config
            .scaling_groups
            .get("primary")
            .unwrap();
        assert_eq!(group.provider.as_ref().unwrap().provider_type, "aws-ecs");
        assert_eq!(
            group.provider.as_ref().unwrap().nexus_endpoint,
            "https://aws-lambda.example.com"
        );
        assert_eq!(group.scaler.as_ref().unwrap().scaler_type, "no-sync");
        assert_eq!(
            group.task_queue_types,
            vec![DeploymentTaskQueueType::Workflow]
        );
        assert_eq!(updated.record.last_modifier_identity, "operator-a");

        let mut repeat_with_invalid_body =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-c");
        repeat_with_invalid_body
            .removals
            .insert("primary".to_string());
        repeat_with_invalid_body.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("invalid", "invalid"),
                update_mask: vec!["unknown".to_string()],
            },
        );
        registry
            .update_compute_config(repeat_with_invalid_body)
            .await
            .unwrap();
        let after_repeat = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(
            after_repeat.record.compute_config,
            updated.record.compute_config
        );

        let mut remove =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-d");
        remove.removals.insert("primary".to_string());
        registry.update_compute_config(remove).await.unwrap();
        let removed = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert!(removed.record.compute_config.scaling_groups.is_empty());
    }

    #[tokio::test]
    async fn compute_config_commit_emits_one_non_blocking_reconcile_hint() {
        let (registry, _) = registry_with_store();
        let sink = Arc::new(RecordingReconcileSink::default());
        registry.set_worker_compute_reconcile_sink(sink.clone());
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .expect("deployment create");
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .expect("version create");

        let mut update =
            compute_update_cmd(namespace_id, "deployment-a", Some("build-a"), "compute-a");
        update.updates.insert(
            "primary".to_owned(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("remote-provider", "no-sync"),
                update_mask: vec!["provider".to_owned(), "scaler".to_owned()],
            },
        );
        registry
            .update_compute_config(update.clone())
            .await
            .expect("compute-config update");
        registry
            .update_compute_config(update)
            .await
            .expect("idempotent replay");

        assert_eq!(
            *sink
                .0
                .lock()
                .expect("recording reconcile-sink lock poisoned"),
            vec![ControllerInstanceKey {
                namespace_id,
                deployment_name: DeploymentId("deployment-a".to_owned()),
                build_id: RuntimeBuildId("build-a".to_owned()),
            }]
        );
    }

    #[tokio::test]
    async fn validate_compute_config_checks_input_without_registry_mutation_or_version_lookup() {
        let (registry, store) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();
        let before = store
            .load_deployment(&deployment_key(namespace_id, "deployment-a"))
            .await
            .unwrap();

        let mut valid = validate_compute_cmd(namespace_id, "deployment-a", Some("missing-build"));
        valid.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-lambda", "rate-based"),
                update_mask: vec!["provider.type".to_string()],
            },
        );
        registry.validate_compute_config(valid).await.unwrap();
        let after = store
            .load_deployment(&deployment_key(namespace_id, "deployment-a"))
            .await
            .unwrap();
        assert_eq!(after, before);

        let invalid_selector = validate_compute_cmd(namespace_id, "deployment-a", None);
        assert!(matches!(
            registry
                .validate_compute_config(invalid_selector)
                .await
                .unwrap_err(),
            RegistryError::InvalidArgument(_)
        ));

        let mut invalid_mask =
            validate_compute_cmd(namespace_id, "deployment-a", Some("missing-build"));
        invalid_mask.updates.insert(
            "primary".to_string(),
            ComputeConfigScalingGroupUpdate {
                scaling_group: scaling_group("aws-lambda", "rate-based"),
                update_mask: vec!["provider.unknown".to_string()],
            },
        );
        assert!(matches!(
            registry
                .validate_compute_config(invalid_mask)
                .await
                .unwrap_err(),
            RegistryError::InvalidArgument(_)
        ));
    }

    #[tokio::test]
    async fn update_version_metadata_applies_upserts_removals_and_returns_full_metadata() {
        let (registry, _) = registry_with_store();
        let namespace_id = NamespaceId::new();
        registry
            .create_deployment(create_cmd(namespace_id, "deployment-a", "request-a"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(
                namespace_id,
                "deployment-a",
                "build-a",
                "version-request-a",
            ))
            .await
            .unwrap();

        let mut upsert = metadata_cmd(namespace_id, "deployment-a", Some("build-a"), "");
        upsert
            .upsert_entries
            .insert("pipeline".to_string(), Payload::new("build-123"));
        upsert
            .upsert_entries
            .insert("owner".to_string(), Payload::new("team-a"));
        let first = registry.update_version_metadata(upsert).await.unwrap();
        assert_eq!(first.metadata.entries.len(), 2);
        assert_eq!(first.last_modifier_identity, "operator-a");

        let mut update = metadata_cmd(namespace_id, "deployment-a", None, "deployment-a:build-a");
        update
            .upsert_entries
            .insert("pipeline".to_string(), Payload::new("build-456"));
        update.remove_entries.insert("owner".to_string());
        let second = registry.update_version_metadata(update).await.unwrap();
        assert_eq!(second.metadata.entries.len(), 1);
        assert_eq!(
            second.metadata.entries.get("pipeline"),
            Some(&Payload::new("build-456"))
        );
        assert!(!second.metadata.entries.contains_key("owner"));

        let described = registry
            .describe_version(describe_version_cmd(
                namespace_id,
                "deployment-a",
                Some("build-a"),
                "",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(described.record.metadata, second.metadata);
        assert_eq!(described.record.last_modifier_identity, "operator-a");

        let mut overlap = metadata_cmd(namespace_id, "deployment-a", Some("build-a"), "");
        overlap
            .upsert_entries
            .insert("pipeline".to_string(), Payload::new("ignored"));
        overlap.remove_entries.insert("pipeline".to_string());
        assert!(matches!(
            registry.update_version_metadata(overlap).await.unwrap_err(),
            RegistryError::InvalidArgument(_)
        ));
    }

    #[test]
    fn legacy_version_strings_parse_format_and_reject_malformed_values() {
        let deployment = DeploymentName("deployment-a".to_string());
        let build = BuildId("build-a".to_string());
        let formatted = format_legacy_version_string(&deployment, &build);
        assert_eq!(formatted, "deployment-a.build-a");
        assert_eq!(
            parse_legacy_version_string(&formatted).unwrap().unwrap(),
            WorkerDeploymentVersionKey {
                deployment_name: deployment.clone(),
                build_id: build.clone(),
            }
        );
        assert_eq!(
            parse_legacy_version_string("deployment-a:build-a")
                .unwrap()
                .unwrap(),
            WorkerDeploymentVersionKey {
                deployment_name: deployment,
                build_id: build,
            }
        );
        assert!(parse_legacy_version_string("").unwrap().is_none());
        assert!(
            parse_legacy_version_string(UNVERSIONED_VERSION_SENTINEL)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            parse_legacy_version_string("malformed"),
            Err(RegistryError::InvalidArgument(_))
        ));
    }
}
