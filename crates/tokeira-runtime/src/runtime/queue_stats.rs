//! Read-only task queue observations for queue and deployment describes.
//! A dispatch destination can change while work waits. Attribute the durable
//! backlog by pin before applying a ramp, independently of which worker polls.

use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

use anyhow::Result;
use tokeira_kernel::{LoadedRun, VersioningBehavior, WorkflowState};
use tokeira_storage::{
    ActivityDiscoveryRange, DeploymentTaskQueueType, RunRepository, StoredWorkerDeployment,
    VersionTaskQueue, WorkerDeploymentVersionKey, WorkflowDiscoveryRange, WorkflowDispatchRouting,
    codec::skip_unreadable_run, derive_activity_dispatch, derive_workflow_dispatch,
};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, QueueKey, RunKey, TaskKind, TaskQueueName,
    execution_home_bundle,
};

use super::{TokeiraRuntime, add_dispatch_stat};
use crate::{
    HeldQueueStats, NexusQueueKey, PollMatch, PriorityBacklogStats, RegistryError, VersionView,
    aggregate_priority_stats,
    deployment_registry::{DeploymentRegistry, queue_routing, task_queue_family_name},
    discovery::PAGE_SIZE,
    format_external_version_string, merge_priority_stats,
};

/// Priority bands keyed by the external deployment version. The empty key
/// holds the unversioned remainder after attribution.
pub type TaskQueueVersionStats = BTreeMap<String, PriorityBacklogStats>;

/// How one queue type's default work is divided among versions.
#[derive(Debug, Default)]
pub(crate) struct Versions {
    /// The default queue and each version that polled the queue. Only a
    /// describe lists them.
    members: BTreeMap<String, QueueKey>,
    current: Option<String>,
    ramping: Option<String>,
    percentage: f32,
}

/// The physical queue that a poll reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PolledVersion {
    /// The default queue, or a sticky queue, which has no other.
    Default,
    /// A deployment version's queue, by its external version.
    Version(String),
    /// The queue of a legacy build that belongs to no deployment.
    LegacyBuild,
}

impl PolledVersion {
    pub(crate) fn of(queue: &QueueKey) -> Self {
        Self::new(queue.deployment.as_ref(), queue.build_id.as_ref())
    }

    pub(crate) fn new(deployment: Option<&DeploymentId>, build_id: Option<&BuildId>) -> Self {
        match (deployment, build_id) {
            (None, None) => Self::Default,
            (None, Some(_)) => Self::LegacyBuild,
            (Some(deployment), build_id) => Self::Version(format!(
                "{}:{}",
                deployment.0,
                build_id.map_or("", |build_id| build_id.0.as_str())
            )),
        }
    }
}

fn version_id(version: &WorkerDeploymentVersionKey) -> String {
    format_external_version_string(&version.deployment_name, &version.build_id)
}

fn task_queue_type(kind: TaskKind) -> DeploymentTaskQueueType {
    match kind {
        TaskKind::Workflow => DeploymentTaskQueueType::Workflow,
        TaskKind::Activity => DeploymentTaskQueueType::Activity,
    }
}

/// A queue's name and type as deployments record them, by family for a named
/// partition.
fn membership(
    task_queue: &TaskQueueName,
    task_queue_type: DeploymentTaskQueueType,
) -> VersionTaskQueue {
    VersionTaskQueue {
        name: task_queue_family_name(&task_queue.0).to_owned(),
        task_queue_type,
    }
}

/// The queue of the work on `queue` that is bound to no version. The kind has no
/// Nexus, whose broker has keys of its own.
fn unversioned_queue(namespace_id: NamespaceId, queue: &VersionTaskQueue) -> QueueKey {
    QueueKey {
        namespace_id,
        task_queue: TaskQueueName(queue.name.clone()),
        task_kind: if queue.task_queue_type == DeploymentTaskQueueType::Activity {
            TaskKind::Activity
        } else {
            TaskKind::Workflow
        },
        deployment: None,
        build_id: None,
    }
}

impl Versions {
    /// The versions that polled `queue`'s name for `task_queue_type`, and how
    /// that type's work is routed among them. The type is separate from the
    /// queue's kind because the kind has no Nexus.
    fn for_queue(
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        deployments: &[StoredWorkerDeployment],
    ) -> Self {
        let membership = membership(&queue.task_queue, task_queue_type);
        let mut versions = Self::routed(&membership, deployments);
        versions.members.insert(
            String::new(),
            QueueKey {
                deployment: None,
                build_id: None,
                ..queue.clone()
            },
        );
        for deployment in deployments {
            for version in deployment.versions.values() {
                if version.polled_task_queues.contains(&membership) {
                    versions.members.insert(
                        format_external_version_string(&deployment.name, &version.build_id),
                        QueueKey {
                            deployment: Some(DeploymentId(deployment.name.0.clone())),
                            build_id: Some(BuildId(version.build_id.0.clone())),
                            ..queue.clone()
                        },
                    );
                }
            }
        }
        versions
    }

    #[cfg(test)]
    pub(crate) fn splitting(current: Option<&str>, ramping: Option<&str>, percentage: f32) -> Self {
        Self {
            members: BTreeMap::new(),
            current: current.map(str::to_owned),
            ramping: ramping.map(str::to_owned),
            percentage,
        }
    }

    /// The routing that `deployments` give one queue, with no members.
    fn routed(queue: &VersionTaskQueue, deployments: &[StoredWorkerDeployment]) -> Self {
        let Some(config) = queue_routing(deployments, queue) else {
            return Self::default();
        };
        Self {
            members: BTreeMap::new(),
            current: config.current_version.as_ref().map(version_id),
            ramping: config.ramping_version.as_ref().map(version_id),
            percentage: config.ramping_version_percentage,
        }
    }

    /// The same routing from what this node already holds, for a decision that
    /// may not wait. With none held, the default queue keeps all of its work.
    pub(crate) fn held(
        registry: Option<&DeploymentRegistry>,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_queue_type: DeploymentTaskQueueType,
    ) -> Self {
        registry
            .and_then(|registry| registry.held_deployments(namespace_id))
            .map(|deployments| Self::routed(&membership(task_queue, task_queue_type), &deployments))
            .unwrap_or_default()
    }

    /// The parts of the default queue's statistics that go to named versions.
    ///
    /// Compute both from the same input. Rounding one and using subtraction
    /// for the other would undercount one version on odd bands
    /// (service/matching/task_queue_partition_manager.go:1396-1409,1453-1477,1750-1822 @ v1.32.0).
    fn shares(&self, default: &PriorityBacklogStats) -> Vec<(&String, PriorityBacklogStats)> {
        [(&self.current, false), (&self.ramping, true)]
            .into_iter()
            .filter_map(|(target, ramping)| {
                let share = unversioned_share(default.clone(), self.percentage, ramping);
                Some((target.as_ref()?, share))
            })
            .collect()
    }

    fn attribute(&self, stats: &mut TaskQueueVersionStats) {
        if self.current.is_none() && self.ramping.is_none() {
            return;
        }
        let mut remainder = stats.remove("").unwrap_or_default();
        for (target, share) in self.shares(&remainder.clone()) {
            // Only the parts assigned to named targets leave the default queue.
            subtract_share(&mut remainder, &share);
            merge_priority_stats(stats.entry(target.clone()).or_default(), share);
        }
        stats.insert(String::new(), remainder);
    }

    /// The statistics that matching gives a poll: its own queue's, adjusted by
    /// the parts of the default queue that go to versions. `own` is empty for a
    /// poll on the default queue
    /// (service/matching/task_queue_partition_manager.go:864-886,1430-1476 @ v1.32.0).
    pub(crate) fn polled_stats(
        &self,
        default: PriorityBacklogStats,
        mut own: PriorityBacklogStats,
        polled: &PolledVersion,
    ) -> PriorityBacklogStats {
        let id = match polled {
            PolledVersion::Default => String::new(),
            PolledVersion::Version(id) => id.clone(),
            // Matching knows a legacy build's queue as unversioned, and takes
            // from it what the default queue gives to versions, although none
            // of that work is on it
            // (service/matching/physical_task_queue_key.go:162-170 and
            // service/matching/task_queue_partition_manager.go:1434-1465 @ v1.32.0).
            PolledVersion::LegacyBuild => {
                for (_, share) in self.shares(&default) {
                    subtract_share(&mut own, &share);
                }
                return own;
            }
        };
        let mut stats = TaskQueueVersionStats::from([(String::new(), default)]);
        merge_priority_stats(stats.entry(id.clone()).or_default(), own);
        self.attribute(&mut stats);
        stats.remove(&id).unwrap_or_default()
    }
}

/// Take a version's share from the bands that `stats` has
/// (service/matching/task_queue_partition_manager.go:1834-1863 @ v1.32.0).
fn subtract_share(stats: &mut PriorityBacklogStats, share: &PriorityBacklogStats) {
    for (key, band) in share {
        let Some(remaining) = stats.get_mut(key) else {
            continue;
        };
        remaining.count = remaining.count.saturating_sub(band.count);
        remaining.add_rate = (remaining.add_rate - band.add_rate).max(0.0);
        remaining.dispatch_rate = (remaining.dispatch_rate - band.dispatch_rate).max(0.0);
        if remaining.count == 0 {
            remaining.oldest_age = Duration::ZERO;
        }
    }
}

/// The queue whose routing divides a workflow poll's statistics.
///
/// A sticky queue follows its normal queue, so work waiting on it for the
/// worker that holds the cache still counts for the current version. With a
/// current version and no ramp, nothing is left for the sticky queue, and its
/// polls are never told to add a poller. A sticky poll that names no normal
/// queue has no routing, and keeps all of its queue's work
/// (service/matching/user_data_manager.go:277-290 and
/// service/matching/task_queue_partition_manager.go:1370-1476 @ v1.32.0).
fn workflow_routing_queue<'a>(
    queue: &'a QueueKey,
    normal_queue: Option<&'a QueueKey>,
    sticky: bool,
) -> Option<&'a QueueKey> {
    if sticky { normal_queue } else { Some(queue) }
}

/// Split the default queue before merging with a version's pinned work.
/// A zero ramp has no ramping share, including no rate-limit flag.
pub fn unversioned_share(
    mut source: PriorityBacklogStats,
    percentage: f32,
    ramping: bool,
) -> PriorityBacklogStats {
    if percentage <= 0.0 {
        return if ramping {
            PriorityBacklogStats::new()
        } else {
            source
        };
    }
    let share = if ramping {
        percentage
    } else {
        100.0 - percentage
    };
    let rate_share = |rate: f32| {
        let ramp_rate = rate * percentage / 100.0;
        if ramping { ramp_rate } else { rate - ramp_rate }
    };
    for band in source.values_mut() {
        band.count = (band.count as f64 * f64::from(share) / 100.0).ceil() as usize;
        if band.count == 0 {
            band.oldest_age = Duration::ZERO;
        }
        band.add_rate = rate_share(band.add_rate);
        band.dispatch_rate = rate_share(band.dispatch_rate);
    }
    source
}

fn pin(state: &WorkflowState) -> Option<String> {
    if state.effective_behavior() != VersioningBehavior::Pinned {
        return None;
    }
    state
        .effective_deployment()
        .map(|v| format!("{}:{}", v.deployment_name, v.build_id))
}

fn queue_id(queue: &QueueKey) -> String {
    match (&queue.deployment, &queue.build_id) {
        (Some(deployment), Some(build)) => format!("{}:{}", deployment.0, build.0),
        _ => String::new(),
    }
}

impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// Observe all member versions of one normal queue type. A pollers-only
    /// describe needs the keys but must not scan dispatch rows.
    pub async fn task_queue_stats_by_version(
        &self,
        queue: &QueueKey,
        report_stats: bool,
    ) -> Result<TaskQueueVersionStats, RegistryError> {
        self.type_stats_by_version(queue, task_queue_type(queue.task_kind), report_stats)
            .await
    }

    /// Observe all member versions of one Nexus queue. As above, a pollers-only
    /// describe needs only the keys.
    pub async fn nexus_queue_stats_by_version(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        report_stats: bool,
    ) -> Result<TaskQueueVersionStats, RegistryError> {
        let queue = QueueKey {
            namespace_id,
            task_queue: task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        self.type_stats_by_version(&queue, DeploymentTaskQueueType::Nexus, report_stats)
            .await
    }

    async fn type_stats_by_version(
        &self,
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        report_stats: bool,
    ) -> Result<TaskQueueVersionStats, RegistryError> {
        let deployments = match self.deployment_registry() {
            Some(registry) => registry.stats_deployments(queue.namespace_id).await?,
            None => Default::default(),
        };
        let versions = Versions::for_queue(queue, task_queue_type, &deployments);
        if !report_stats {
            return Ok(versions
                .members
                .into_keys()
                .map(|id| (id, PriorityBacklogStats::new()))
                .collect());
        }
        let held = self
            .held_stats(task_queue_type, versions.members.values())
            .await;
        Ok(self
            .version_stats(queue, task_queue_type, &versions, held)
            .await)
    }

    /// The poller scaling decision for a workflow poll on `queue` that matched,
    /// or `None` for no decision. It reads and waits for no storage.
    pub async fn workflow_poller_scaling_decision(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        matched: &PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
        sticky: bool,
    ) -> Option<i32> {
        self.broker
            .poller_scaling_decision(queue, matched, poll_started, recent_pollers, sticky, || {
                match workflow_routing_queue(queue, normal_queue, sticky) {
                    Some(queue) => self.held_versions(queue),
                    None => Versions::default(),
                }
            })
            .await
    }

    /// The same for an activity poll.
    pub async fn activity_poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        self.activity_broker
            .poller_scaling_decision(queue, matched, poll_started, recent_pollers, || {
                self.held_versions(queue)
            })
            .await
    }

    fn held_versions(&self, queue: &QueueKey) -> Versions {
        Versions::held(
            self.deployment_registry().as_ref(),
            queue.namespace_id,
            &queue.task_queue,
            task_queue_type(queue.task_kind),
        )
    }

    /// Fill the requested memberships from the same per-type statistics as
    /// DescribeTaskQueue (service/matching/matching_engine.go:1744-1768 @ v1.32.0).
    pub async fn populate_version_stats(
        &self,
        namespace_id: NamespaceId,
        view: &mut VersionView,
    ) -> Result<(), RegistryError> {
        let Some(registry) = self.deployment_registry() else {
            return Ok(());
        };
        let deployments = registry.stats_deployments(namespace_id).await?;
        let version = WorkerDeploymentVersionKey {
            deployment_name: view.deployment_name.clone(),
            build_id: view.build_id.clone(),
        };
        let queues = view
            .task_queues
            .iter()
            .map(|membership| membership.task_queue.clone())
            .collect();
        // Each queue's rates are on its home. Temporal asks there too, and fails
        // the describe if one home fails
        // (service/matching/matching_engine.go:1744-1768 @ v1.32.0). Here a queue
        // without an answer still shows its stored backlog.
        let mut elsewhere = registry
            .stats_held_elsewhere(namespace_id, &version, &queues)
            .await;
        let id = version_id(&version);
        for membership in &mut view.task_queues {
            let task_queue_type = membership.task_queue.task_queue_type;
            let queue = unversioned_queue(namespace_id, &membership.task_queue);
            let versions = Versions::for_queue(&queue, task_queue_type, &deployments);
            let held = match elsewhere.remove(&membership.task_queue) {
                Some([unversioned, own]) => {
                    let mut held =
                        BTreeMap::from([(String::new(), unversioned), (id.clone(), own)]);
                    // The other versions don't show here, and get no part of what
                    // this one shows.
                    versions
                        .members
                        .keys()
                        .map(|id| held.remove(id).unwrap_or_default())
                        .collect()
                }
                None if self.is_queue_home(namespace_id, &membership.task_queue.name) => {
                    self.held_stats(task_queue_type, versions.members.values())
                        .await
                }
                // The home gave no answer. If this node was the home before, its
                // memory still has the rates of that time, which say nothing of
                // the queue now.
                None => versions
                    .members
                    .values()
                    .map(|_| HeldQueueStats::default())
                    .collect(),
            };
            let bands = self
                .version_stats(&queue, task_queue_type, &versions, held)
                .await
                .remove(&id)
                .unwrap_or_default();
            membership.stats = Some(aggregate_priority_stats(&bands));
            membership.stats_by_priority_key = Some(bands);
        }
        Ok(())
    }

    /// What this node's memory has on `queues` for `version`: for each queue, the
    /// statistics of the work that is bound to no version, then the version's own.
    /// `None` unless this node is the active home of every queue, because only a
    /// queue's home counts its tasks.
    pub async fn version_stats_held_here(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        queues: &[VersionTaskQueue],
    ) -> Option<Vec<[HeldQueueStats; 2]>> {
        if !queues
            .iter()
            .all(|queue| self.is_queue_home(namespace_id, &queue.name))
        {
            return None;
        }
        let mut answers = Vec::with_capacity(queues.len());
        for queue in queues {
            let unversioned = unversioned_queue(namespace_id, queue);
            let own = QueueKey {
                deployment: Some(DeploymentId(version.deployment_name.0.clone())),
                build_id: Some(BuildId(version.build_id.0.clone())),
                ..unversioned.clone()
            };
            let held = self
                .held_stats(queue.task_queue_type, [&unversioned, &own].into_iter())
                .await;
            answers.push(held.try_into().expect("one answer for each of two queues"));
        }
        Some(answers)
    }

    async fn version_stats(
        &self,
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        versions: &Versions,
        held: Vec<HeldQueueStats>,
    ) -> TaskQueueVersionStats {
        let mut stats = self
            .physical_stats(queue, task_queue_type, &versions.members, held)
            .await;
        versions.attribute(&mut stats);
        stats
    }

    /// What this node's memory has on each of `queues`, in the order given.
    async fn held_stats<'a>(
        &self,
        task_queue_type: DeploymentTaskQueueType,
        queues: impl Iterator<Item = &'a QueueKey> + Send,
    ) -> Vec<HeldQueueStats> {
        let mut held = Vec::new();
        match task_queue_type {
            // Broker snapshots omit retained offers. Their dispatch rows
            // remain authoritative until start, even after handout.
            DeploymentTaskQueueType::Workflow => {
                for queue in queues {
                    held.push(self.broker.backlog_stats_by_priority(queue).await.into());
                }
            }
            DeploymentTaskQueueType::Activity => {
                for queue in queues {
                    let (bands, rate_limited) = self
                        .activity_broker
                        .volatile_backlog_stats_by_priority(queue)
                        .await;
                    held.push(HeldQueueStats {
                        bands,
                        rate_limited,
                    });
                }
            }
            DeploymentTaskQueueType::Nexus => {
                let queues = queues.map(|queue| NexusQueueKey {
                    namespace_id: queue.namespace_id,
                    task_queue: queue.task_queue.clone(),
                    deployment: queue.deployment.clone(),
                    build_id: queue.build_id.clone(),
                });
                let rates = self.nexus_task_broker.rates_by_priority(queues).await;
                held.extend(rates.into_iter().map(HeldQueueStats::from));
            }
            // A version registers no queue without a type.
            DeploymentTaskQueueType::Unspecified => {
                held.extend(queues.map(|_| HeldQueueStats::default()));
            }
        }
        held
    }

    /// Observe one physical source before assigning any unversioned shares.
    pub async fn task_queue_backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> PriorityBacklogStats {
        let id = queue_id(queue);
        let task_queue_type = task_queue_type(queue.task_kind);
        let members = BTreeMap::from([(id.clone(), queue.clone())]);
        let held = self
            .held_stats(task_queue_type, std::iter::once(queue))
            .await;
        self.physical_stats(queue, task_queue_type, &members, held)
            .await
            .remove(&id)
            .unwrap_or_default()
    }

    /// Add the stored tasks of one queue to what its home holds of each member.
    async fn physical_stats(
        &self,
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        members: &BTreeMap<String, QueueKey>,
        held: Vec<HeldQueueStats>,
    ) -> TaskQueueVersionStats {
        let mut stats = BTreeMap::new();
        let mut limited = Vec::new();
        for (id, held) in members.keys().zip(held) {
            if held.rate_limited {
                limited.push(id);
            }
            stats.insert(id.clone(), held.bands);
        }
        let result = match task_queue_type {
            DeploymentTaskQueueType::Workflow => {
                self.workflow_stats(queue, members, &mut stats).await
            }
            DeploymentTaskQueueType::Activity => self.activity_stats(queue, &mut stats).await,
            // Nexus work goes straight to a waiting poller and is never stored, so
            // its queues have rates and no backlog
            // (service/matching/physical_task_queue_manager.go:617-624,663-705 @ v1.32.0).
            DeploymentTaskQueueType::Nexus | DeploymentTaskQueueType::Unspecified => Ok(()),
        };
        if let Err(error) = result {
            tracing::warn!(?error, ?queue, "failed to read dispatch statistics");
        }
        // A delayed match may have only a durable backlog and no rate
        // bands yet. Apply its physical flag after adding those rows
        // (service/matching/physical_task_queue_manager.go:687-701 @ v1.32.0).
        for id in limited {
            if let Some(bands) = stats.get_mut(id) {
                for band in bands.values_mut() {
                    band.rate_limiting_active = true;
                }
            }
        }
        stats
    }

    /// The run behind a counted row. One this node cannot decode is left
    /// out like one that has gone, because it must not end the count of the others.
    /// The metric then says why the statistics read low.
    pub(super) async fn load_counted(&self, run_key: RunKey) -> Result<Option<WorkflowState>> {
        match self.repo.load_run(run_key).await {
            Ok(LoadedRun::Existing(state)) => Ok(Some(state)),
            Ok(LoadedRun::Absent) => Ok(None),
            Err(error) if skip_unreadable_run(run_key, "queue statistics", &error) => {
                metrics::counter!(crate::metrics::QUEUE_STATS_SKIPS_TOTAL, "reason" => "unreadable")
                    .increment(1);
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn workflow_stats(
        &self,
        queue: &QueueKey,
        members: &BTreeMap<String, QueueKey>,
        stats: &mut TaskQueueVersionStats,
    ) -> Result<()> {
        // Share the existing four-page diagnostic budget across all routes.
        // Live intent is one family range, even for many selected versions.
        let mut pages_left = 4;
        let limit = NonZeroU32::new(PAGE_SIZE).expect("nonzero page");
        let exact = members.iter().filter_map(|(id, member)| {
            Some((
                Some(id),
                WorkflowDispatchRouting::Exact {
                    deployment: member.deployment.clone()?,
                    build_id: member.build_id.clone(),
                },
            ))
        });
        for (id, routing) in std::iter::once((None, WorkflowDispatchRouting::Live)).chain(exact) {
            let range = WorkflowDiscoveryRange {
                namespace_id: queue.namespace_id,
                queue_name: queue.task_queue.clone(),
                routing,
            };
            let mut after = None;
            loop {
                if pages_left == 0 {
                    return Ok(());
                }
                pages_left -= 1;
                let page = self
                    .repo
                    .list_workflow_dispatch_page(&range, after, limit)
                    .await?;
                for row in &page.candidates {
                    if !range.matches(row) {
                        continue;
                    }
                    let source = if let Some(id) = id {
                        id.clone()
                    } else {
                        // A Live row can still carry a pinned override. Validate
                        // it against the run, but never use the sampled worker
                        // destination as the spool queue (service/matching/task_queue_partition_manager.go:2198-2206,2236-2239 @ v1.32.0).
                        let Some(state) = self.load_counted(row.incarnation.run_key).await? else {
                            continue;
                        };
                        if derive_workflow_dispatch(&state, row.execution_home).as_ref()
                            != Some(row)
                        {
                            continue;
                        }
                        pin(&state).unwrap_or_default()
                    };
                    if let Some(bands) = stats.get_mut(&source) {
                        add_dispatch_stat(bands, row, self.clock.now());
                    }
                }
                if page.exhausted {
                    break;
                }
                after = page.last_examined;
            }
        }
        Ok(())
    }

    async fn activity_stats(
        &self,
        queue: &QueueKey,
        stats: &mut TaskQueueVersionStats,
    ) -> Result<()> {
        let range = ActivityDiscoveryRange {
            namespace_id: queue.namespace_id,
            queue_name: queue.task_queue.clone(),
        };
        let now = self.clock.now();
        let shard_count = self
            .shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .shard_count();
        let mut after = None;
        let limit = NonZeroU32::new(PAGE_SIZE).expect("nonzero page");
        // Use the same four-page observation bound as workflow statistics.
        for _ in 0..4 {
            let page = self
                .repo
                .list_activity_dispatch_page(&range, now, after, limit)
                .await?;
            for candidate in page.candidates {
                let row = match candidate.row {
                    Ok(row) => row,
                    Err(error) => {
                        tracing::warn!(?error, "activity statistics row decode failed");
                        continue;
                    }
                };
                if !range.matches(&row) {
                    continue;
                }
                let Some(state) = self.load_counted(row.incarnation.run_key).await? else {
                    continue;
                };
                let home = execution_home_bundle(
                    state.namespace_id.0.as_bytes(),
                    state.workflow_id.0.as_bytes(),
                    shard_count,
                );
                if derive_activity_dispatch(&state, home)?.get(&row.key) != Some(&row) {
                    continue;
                }
                // A pin follows the workflow only on a member activity queue.
                // Other activities share the unversioned source, including
                // auto-upgrade tasks (service/matching/task_queue_partition_manager.go:2186-2206,2236-2239 @ v1.32.0).
                let source = if !state.has_routing_versioning_info() {
                    queue_id(&row.queue)
                } else {
                    pin(&state)
                        .filter(|id| stats.contains_key(id))
                        .unwrap_or_default()
                };
                let Some(bands) = stats.get_mut(&source) else {
                    continue;
                };
                let priority =
                    crate::task_ordering::effective_priority(row.priority.as_ref(), None);
                let band = bands.entry(i32::from(priority.priority_key)).or_default();
                band.count += 1;
                let age = (now - row.dispatch_at).try_into().unwrap_or_default();
                band.oldest_age = band.oldest_age.max(age);
            }
            if page.exhausted {
                break;
            }
            after = page.last_examined;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BrokerBacklogStats, DescribeVersion, NexusTaskRequest, RegisterPolledDeployment,
        SetCurrent, SetRamping,
        discovery::tests::{home, transition, unreadable_state},
        runtime::{
            activity_backlog_tests::{activity_queue, fixture},
            discovery_tests::{runtime, stop},
        },
    };
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use proptest::prelude::*;
    use std::sync::Arc;
    use tokeira_kernel::{WorkerDeploymentVersionRef, state::WorkflowVersioningInfo};
    use tokeira_storage::{BuildId as StoredBuildId, DeploymentName, InMemoryStore, WriteFence};
    use tokeira_types::{ShardId, StickyAffinity, WorkerIdentity};

    #[test]
    fn ramp_to_unversioned_keeps_only_the_unassigned_remainder() {
        let versions = Versions {
            current: Some("blue".into()),
            percentage: 25.5,
            ..Default::default()
        };
        let source = BrokerBacklogStats {
            count: 5,
            oldest_age: Duration::from_secs(8),
            add_rate: 100.0,
            dispatch_rate: 50.0,
            rate_limiting_active: true,
        };
        let mut stats = BTreeMap::from([(String::new(), BTreeMap::from([(2, source)]))]);
        versions.attribute(&mut stats);
        assert_eq!(
            stats[""][&2],
            BrokerBacklogStats {
                count: 1,
                add_rate: 25.5,
                dispatch_rate: 12.75,
                ..source
            }
        );
        assert_eq!(
            stats["blue"][&2],
            BrokerBacklogStats {
                count: 4,
                add_rate: 74.5,
                dispatch_rate: 37.25,
                ..source
            }
        );
    }

    proptest! {
        // Feature: v132-batch-operations-and-workers, Property 10a: version shares round independently by priority
        // Only named targets absorb the rounded shares, each on top of its own pins.
        #[test]
        fn version_shares_round_independently_by_priority(
            bands in prop::collection::vec((0usize..100, 0usize..10, 0usize..10), 1..=5),
            pct in 0usize..=100, current in any::<bool>(), ramp in any::<bool>(),
        ) {
            let versions = Versions {
                current: current.then(|| "c".into()),
                ramping: ramp.then(|| "r".into()),
                percentage: pct as f32, ..Default::default()
            };
            let mut stats = TaskQueueVersionStats::new();
            for (i, &(total, pinned_c, pinned_r)) in bands.iter().enumerate() {
                for (id, count) in [("", total), ("c", pinned_c), ("r", pinned_r)] {
                    stats.entry(id.into()).or_default().insert(i as i32 + 1, BrokerBacklogStats {
                        count, oldest_age: Duration::from_secs(u64::from(count > 0)),
                        ..Default::default()
                    });
                }
            }
            versions.attribute(&mut stats);
            for (i, &(total, pinned_c, pinned_r)) in bands.iter().enumerate() {
                let c = if current { (total * (100-pct)).div_ceil(100) } else { 0 };
                let r = if ramp { (total * pct).div_ceil(100) } else { 0 };
                for (id, count) in [("", total.saturating_sub(c+r)), ("c", pinned_c+c), ("r", pinned_r+r)] {
                    let band = stats[id][&(i as i32 + 1)];
                    prop_assert_eq!(band.count, count);
                    prop_assert_eq!(band.oldest_age.is_zero(), count == 0);
                }
            }
        }

        // Feature: v132-batch-operations-and-workers, Property 10c: a poll's statistics are the ones a describe shows for its version
        #[test]
        fn a_poll_reads_the_statistics_that_a_describe_shows(
            bands in prop::collection::vec((0usize..100, 0usize..10, 0usize..20, 0usize..20), 1..=5),
            pct in 0usize..=100, current in any::<bool>(), ramp in any::<bool>(),
        ) {
            let versions = Versions::splitting(
                current.then_some("d:c"),
                ramp.then_some("d:r"),
                pct as f32,
            );
            let mut default = PriorityBacklogStats::new();
            let mut own = PriorityBacklogStats::new();
            for (i, &(waiting, pinned, added, dispatched)) in bands.iter().enumerate() {
                for (stats, count) in [(&mut default, waiting), (&mut own, pinned)] {
                    stats.insert(i as i32 + 1, BrokerBacklogStats {
                        count,
                        oldest_age: Duration::from_secs(count as u64),
                        add_rate: added as f32,
                        dispatch_rate: dispatched as f32,
                        rate_limiting_active: false,
                    });
                }
            }
            for id in ["d:c", "d:r", "d:other"] {
                let mut described = TaskQueueVersionStats::from([
                    (String::new(), default.clone()),
                    (id.to_owned(), own.clone()),
                ]);
                versions.attribute(&mut described);
                prop_assert_eq!(
                    &versions.polled_stats(default.clone(), own.clone(), &PolledVersion::Version(id.into())),
                    &described[id]
                );
                prop_assert_eq!(
                    &versions.polled_stats(default.clone(), PriorityBacklogStats::new(), &PolledVersion::Default),
                    &described[""]
                );
            }
            // A legacy build gives up what the versions gain, band by band.
            let legacy = versions.polled_stats(default.clone(), own.clone(), &PolledVersion::LegacyBuild);
            for (key, band) in &own {
                let given: usize = versions
                    .shares(&default)
                    .iter()
                    .map(|(_, share)| share.get(key).map_or(0, |band| band.count))
                    .sum();
                prop_assert_eq!(legacy[key].count, band.count.saturating_sub(given));
            }
        }
    }

    #[test]
    fn a_polled_queue_is_named_by_its_deployment_and_build() {
        let new = |deployment: Option<&str>, build: Option<&str>| {
            PolledVersion::new(
                deployment.map(|name| DeploymentId(name.into())).as_ref(),
                build.map(|id| BuildId(id.into())).as_ref(),
            )
        };
        assert_eq!(new(None, None), PolledVersion::Default);
        assert_eq!(new(None, Some("1.0")), PolledVersion::LegacyBuild);
        assert_eq!(
            new(Some("d"), Some("1.0")),
            PolledVersion::Version("d:1.0".into())
        );
    }

    /// A match that saw one aged task on the default queue.
    fn aged_match() -> PollMatch {
        let mut backlog = crate::MatchBacklog::default();
        backlog.default.add(3, 1, Duration::from_secs(1));
        PollMatch {
            at: tokio::time::Instant::now(),
            retried_at: None,
            backlog,
        }
    }

    // Routing belongs to a queue's name and type, and a sticky queue has its
    // normal queue's (service/matching/user_data_manager.go:277-290 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_decision_follows_the_routing_of_the_queue_it_is_for() {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let runtime = runtime(store.clone(), home(0)).with_worker_deployment_repository(store);
        runtime.ready().await.unwrap();
        let registry = runtime.deployment_registry().unwrap();
        let normal = QueueKey {
            task_kind: TaskKind::Workflow,
            ..activity_queue()
        };
        let deployment_name = DeploymentName("orders".into());
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: normal.namespace_id,
                deployment_name: deployment_name.clone(),
                build_id: StoredBuildId("blue".into()),
                task_queue: normal.task_queue.0.clone(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
                identity: "blue".into(),
            })
            .await
            .unwrap();
        registry
            .set_current_version(SetCurrent {
                namespace_id: normal.namespace_id,
                deployment_name,
                build_id: Some(StoredBuildId("blue".into())),
                identity: "operator".into(),
                conflict_token: None,
                allow_no_pollers: false,
                ignore_missing_task_queues: false,
            })
            .await
            .unwrap();
        registry
            .stats_deployments(normal.namespace_id)
            .await
            .unwrap();
        let blue = QueueKey {
            deployment: Some(DeploymentId("orders".into())),
            build_id: Some(BuildId("blue".into())),
            ..normal.clone()
        };
        let partition = QueueKey {
            task_queue: TaskQueueName(format!("/_sys/{}/1", normal.task_queue.0)),
            ..blue.clone()
        };
        let sticky = QueueKey {
            task_queue: TaskQueueName("sticky".into()),
            ..blue.clone()
        };
        let matched = aged_match();
        for (queue, normal_queue, sticky, expected) in [
            (&blue, None, false, Some(1)),
            (&partition, None, false, Some(1)),
            (&normal, None, false, None),
            (&sticky, Some(&normal), true, None),
            (&sticky, None, true, Some(1)),
        ] {
            assert_eq!(
                runtime
                    .workflow_poller_scaling_decision(
                        queue,
                        normal_queue,
                        &matched,
                        matched.at,
                        1,
                        sticky,
                    )
                    .await,
                expected,
                "{queue:?} {normal_queue:?}"
            );
        }
        // No version polls the activity queue of that name.
        let activity = QueueKey {
            task_kind: TaskKind::Activity,
            ..normal
        };
        assert_eq!(
            runtime
                .activity_poller_scaling_decision(&activity, &matched, matched.at, 1)
                .await,
            Some(1)
        );
        stop(&runtime).await;
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_describe_and_backlog_share_winners_from_different_deployments() {
        let clock = Arc::new(crate::test_clock::TestClock::new());
        let registry = crate::DeploymentRegistry::with_clock(
            Arc::new(InMemoryStore::default()),
            Default::default(),
            clock,
        );
        let queue = activity_queue();
        let ns = queue.namespace_id;
        let name = &queue.task_queue.0;
        let kinds = [
            DeploymentTaskQueueType::Workflow,
            DeploymentTaskQueueType::Activity,
            DeploymentTaskQueueType::Nexus,
        ];
        let ramp = |deployment: &str, percentage| SetRamping {
            namespace_id: ns,
            deployment_name: DeploymentName(deployment.into()),
            build_id: Some(StoredBuildId("r".into())),
            ramping_percentage: percentage,
            identity: "operator".into(),
            conflict_token: None,
            allow_no_pollers: false,
            ignore_missing_task_queues: false,
        };
        for deployment in ["a", "b"] {
            tokio::time::advance(Duration::from_secs(1)).await;
            for build in ["c", "r"] {
                for kind in kinds {
                    registry
                        .register_polled_deployment(RegisterPolledDeployment {
                            namespace_id: ns,
                            deployment_name: DeploymentName(deployment.into()),
                            build_id: StoredBuildId(build.into()),
                            task_queue: name.clone(),
                            task_queue_type: kind,
                            identity: build.into(),
                        })
                        .await
                        .unwrap();
                }
            }
            registry
                .set_current_version(SetCurrent {
                    namespace_id: ns,
                    deployment_name: DeploymentName(deployment.into()),
                    build_id: Some(StoredBuildId("c".into())),
                    identity: "operator".into(),
                    conflict_token: None,
                    allow_no_pollers: false,
                    ignore_missing_task_queues: false,
                })
                .await
                .unwrap();
            registry
                .set_ramping_version(ramp(deployment, 10.0))
                .await
                .unwrap();
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        registry.set_ramping_version(ramp("a", 25.0)).await.unwrap();
        let config = registry
            .workflow_task_routing_config(ns, name)
            .await
            .unwrap();
        assert_eq!(config.current_version_revision_number, 2);
        assert_eq!(config.ramping_version_revision_number, 3);
        assert_eq!(
            registry
                .activity_task_routing_config(ns, name)
                .await
                .unwrap(),
            config
        );
        assert_eq!(
            registry
                .routing_snapshot(ns)
                .await
                .unwrap()
                .nexus_routing(name),
            config
        );
        for kind in kinds {
            let view = registry
                .task_queue_versioning(ns, name, kind)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(view.current_version, config.current_version);
            assert_eq!(view.ramping_version, config.ramping_version);
            assert_eq!(view.ramping_percentage, 25.0);
            assert_eq!(
                view.update_time,
                config.ramping_version_percentage_changed_time
            );
        }
        let versions = Versions::for_queue(
            &queue,
            DeploymentTaskQueueType::Activity,
            &registry.stats_deployments(ns).await.unwrap(),
        );
        let source = BrokerBacklogStats {
            count: 20,
            ..Default::default()
        };
        let mut stats = BTreeMap::from([(String::new(), BTreeMap::from([(2, source)]))]);
        versions.attribute(&mut stats);
        assert_eq!(stats["b:c"][&2].count, 15);
        assert_eq!(stats["a:r"][&2].count, 5);
    }

    #[tokio::test(start_paused = true)]
    async fn nexus_rates_stay_with_the_version_that_did_the_work_and_show_no_backlog() {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let runtime = runtime(store.clone(), home(0)).with_worker_deployment_repository(store);
        runtime.ready().await.unwrap();
        let registry = runtime.deployment_registry().unwrap();
        let namespace_id = NamespaceId::new();
        let task_queue = TaskQueueName("nexus".into());
        for (build, task_queue_type) in [
            ("blue", DeploymentTaskQueueType::Nexus),
            ("green", DeploymentTaskQueueType::Nexus),
            ("red", DeploymentTaskQueueType::Workflow),
        ] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: DeploymentName("orders".into()),
                    build_id: StoredBuildId(build.into()),
                    task_queue: task_queue.0.clone(),
                    task_queue_type,
                    identity: build.into(),
                })
                .await
                .unwrap();
        }
        let broker = runtime.nexus_task_broker();
        let blue = NexusQueueKey {
            deployment: Some(DeploymentId("orders".into())),
            build_id: Some(BuildId("blue".into())),
            ..NexusQueueKey::unversioned(namespace_id, task_queue.clone())
        };
        for scheduled_event_id in [5, 6] {
            broker
                .publish_workflow_versioned(
                    blue.clone(),
                    RunKey::new(),
                    scheduled_event_id.to_string(),
                    scheduled_event_id,
                    Default::default(),
                    NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".into(),
                        service: "service".into(),
                        operation: "operation".into(),
                        operation_id: scheduled_event_id.to_string(),
                        operation_token: "token".into(),
                    },
                )
                .await;
        }
        assert!(broker.poll_versioned(blue, Duration::ZERO).await.is_some());
        tokio::time::advance(Duration::from_secs(1)).await;

        let stats = runtime
            .nexus_queue_stats_by_version(namespace_id, &task_queue, true)
            .await
            .unwrap();
        let members = ["", "orders:blue", "orders:green"];
        assert!(stats.keys().eq(members));
        assert!(stats[""].is_empty() && stats["orders:green"].is_empty());
        let bands = &stats["orders:blue"];
        assert!(bands.keys().eq([&3]));
        assert!(bands[&3].dispatch_rate > 0.0);
        assert_eq!(bands[&3].add_rate, 2.0 * bands[&3].dispatch_rate);
        assert_eq!(bands[&3].count, 0);
        assert!(bands[&3].oldest_age.is_zero());

        let mut view = registry
            .describe_version(DescribeVersion {
                namespace_id,
                deployment_name: DeploymentName("orders".into()),
                build_id: Some(StoredBuildId("blue".into())),
                version: String::new(),
                report_task_queue_stats: true,
            })
            .await
            .unwrap();
        runtime
            .populate_version_stats(namespace_id, &mut view)
            .await
            .unwrap();
        let described = view.task_queues[0].stats_by_priority_key.as_ref().unwrap();
        assert!(described[&3].dispatch_rate > 0.0);

        let keys = runtime
            .nexus_queue_stats_by_version(namespace_id, &task_queue, false)
            .await
            .unwrap();
        assert!(keys.keys().eq(members));
        assert!(keys.values().all(BTreeMap::is_empty));
        stop(&runtime).await;
    }

    #[tokio::test]
    async fn skipped_activity_queue_keeps_its_backlog_share_and_independent_routing() {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let runtime =
            runtime(store.clone(), home(0)).with_worker_deployment_repository(store.clone());
        runtime.ready().await.unwrap();
        let registry = runtime.deployment_registry().unwrap();
        let queue = activity_queue();
        let namespace_id = queue.namespace_id;
        let deployment_name = DeploymentName("orders".into());
        for (build, kind) in [
            ("C", DeploymentTaskQueueType::Activity),
            ("R", DeploymentTaskQueueType::Workflow),
        ] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: StoredBuildId(build.into()),
                    task_queue: queue.task_queue.0.clone(),
                    task_queue_type: kind,
                    identity: build.into(),
                })
                .await
                .unwrap();
        }
        registry
            .set_current_version(SetCurrent {
                namespace_id,
                deployment_name: deployment_name.clone(),
                build_id: Some(StoredBuildId("C".into())),
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: false,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();
        for build_id in [None, Some(StoredBuildId("R".into()))] {
            registry
                .set_ramping_version(SetRamping {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id,
                    ramping_percentage: 10.0,
                    conflict_token: None,
                    identity: "operator".into(),
                    allow_no_pollers: false,
                    ignore_missing_task_queues: true,
                })
                .await
                .unwrap();
        }
        let mut item = fixture(&queue, &[3; 20], false);
        for behavior in [VersioningBehavior::Pinned, VersioningBehavior::AutoUpgrade] {
            item.next_state.versioning_info = Some(WorkflowVersioningInfo {
                behavior,
                deployment_version: Some(WorkerDeploymentVersionRef {
                    deployment_name: "orders".into(),
                    build_id: "R".into(),
                }),
                ..Default::default()
            });
            for (id, expected) in [("wf-1", Some("C")), ("wf-3", None)] {
                item.next_state.workflow_id.0 = id.into();
                let (actual, revision) = crate::runtime::workflow_task::route_activity_task_queue(
                    Some(&registry),
                    &item.next_state,
                    queue.clone(),
                    0,
                )
                .await
                .unwrap();
                assert_eq!(actual.build_id.as_ref().map(|v| v.0.as_str()), expected);
                assert_eq!(revision, if expected.is_some() { 2 } else { 0 });
            }
        }
        store
            .commit_transition(item.next_state.run_key, item, WriteFence::Unfenced)
            .await
            .unwrap();
        let stats = runtime
            .task_queue_stats_by_version(&queue, true)
            .await
            .unwrap();
        assert_eq!(stats["orders:C"][&3].count, 18);
        assert_eq!(stats[""][&3].count, 2);
        stop(&runtime).await;
    }

    #[derive(Clone, Copy, Debug)]
    enum Backlog {
        Workflows,
        Activities,
        Sticky,
    }

    /// Each run in turn is the unreadable one, so the first case has runs behind it.
    #[test]
    fn an_unreadable_run_does_not_end_the_count_of_the_others() {
        for backlog in [Backlog::Workflows, Backlog::Activities, Backlog::Sticky] {
            let recorder = DebuggingRecorder::new();
            metrics::with_local_recorder(&recorder, || {
                let executor = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                executor.block_on(async {
                    for unreadable in 0..3 {
                        for bytes in [unreadable_state(), Vec::new()] {
                            let counted = count_beside_unreadable(backlog, unreadable, bytes).await;
                            assert_eq!(counted, 2, "{backlog:?}, run {unreadable}");
                        }
                    }
                });
            });
            let left_out: Vec<_> = recorder
                .snapshotter()
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == crate::metrics::QUEUE_STATS_SKIPS_TOTAL)
                .map(|(key, _, _, value)| {
                    let label = key.key().labels().next().unwrap();
                    (label.key().to_owned(), label.value().to_owned(), value)
                })
                .collect();
            assert_eq!(
                left_out,
                [(
                    "reason".to_owned(),
                    "unreadable".to_owned(),
                    DebugValue::Counter(6)
                )],
                "{backlog:?}"
            );
        }
    }

    /// What the statistics count of three runs, one of them unreadable. Activities are
    /// read in the order they were added. The workflow tasks share a time, so their run
    /// keys set the order and can't be random.
    async fn count_beside_unreadable(backlog: Backlog, unreadable: usize, bytes: Vec<u8>) -> usize {
        let mut queue = activity_queue();
        if !matches!(backlog, Backlog::Activities) {
            queue.task_kind = TaskKind::Workflow;
        }
        let sticky = QueueKey {
            task_queue: TaskQueueName("sticky".into()),
            ..queue.clone()
        };
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let runtime = runtime(store.clone(), home(0));
        // The sticky statistics read four pages, one or more for each home, so runs
        // spread over eight homes would be missed.
        let in_first_home = (0..)
            .map(|number| format!("run-{number}"))
            .filter(|id| {
                execution_home_bundle(queue.namespace_id.0.as_bytes(), id.as_bytes(), 8)
                    == ShardId(0)
            })
            .take(3);
        for (index, workflow_id) in in_first_home.enumerate() {
            let mut item = match backlog {
                Backlog::Activities => fixture(&queue, &[3], false),
                Backlog::Workflows | Backlog::Sticky => transition(&queue, index),
            };
            let run = RunKey(uuid::Uuid::from_u128(index as u128 + 1));
            let state = &mut item.next_state;
            state.run_key = run;
            state.workflow_id.0 = workflow_id;
            if matches!(backlog, Backlog::Sticky) {
                let timeout = time::Duration::seconds(30);
                state.sticky = Some(StickyAffinity {
                    sticky_queue: sticky.task_queue.clone(),
                    worker_identity: WorkerIdentity("worker".into()),
                    schedule_to_start_timeout: timeout,
                });
                let pending = state.pending_workflow_task.as_mut().unwrap();
                pending.schedule_to_start_deadline = Some(pending.scheduled_at + timeout);
            }
            store
                .commit_transition(run, item, WriteFence::Unfenced)
                .await
                .unwrap();
            if index == unreadable {
                store.replace_state_blob(run, bytes.clone()).await;
            }
        }
        let stats = match backlog {
            Backlog::Sticky => {
                runtime
                    .sticky_task_queue_backlog_stats_by_priority(&sticky)
                    .await
            }
            Backlog::Workflows | Backlog::Activities => {
                runtime.task_queue_backlog_stats_by_priority(&queue).await
            }
        };
        stop(&runtime).await;
        aggregate_priority_stats(&stats).count
    }

    #[tokio::test]
    async fn auto_upgrade_activities_share_a_source_and_pinned_activities_stay_on_their_version() {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let runtime =
            runtime(store.clone(), home(0)).with_worker_deployment_repository(store.clone());
        runtime.ready().await.unwrap();
        let registry = runtime.deployment_registry().unwrap();
        let queue = activity_queue();
        let namespace_id = queue.namespace_id;
        for build in ["blue", "green"] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: DeploymentName("orders".into()),
                    build_id: StoredBuildId(build.into()),
                    task_queue: queue.task_queue.0.clone(),
                    task_queue_type: DeploymentTaskQueueType::Activity,
                    identity: build.into(),
                })
                .await
                .unwrap();
        }
        registry
            .set_current_version(SetCurrent {
                namespace_id,
                deployment_name: DeploymentName("orders".into()),
                build_id: Some(StoredBuildId("blue".into())),
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: false,
            })
            .await
            .unwrap();
        registry
            .set_ramping_version(SetRamping {
                namespace_id,
                deployment_name: DeploymentName("orders".into()),
                build_id: Some(StoredBuildId("green".into())),
                ramping_percentage: 30.0,
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: false,
            })
            .await
            .unwrap();
        for (behavior, priorities) in [
            (VersioningBehavior::AutoUpgrade, vec![3; 20]),
            (VersioningBehavior::Pinned, vec![2, 2]),
        ] {
            let mut item = fixture(&queue, &priorities, false);
            item.next_state.workflow_id.0 = format!("activities-{behavior:?}");
            item.next_state.versioning_info = Some(WorkflowVersioningInfo {
                behavior,
                deployment_version: Some(WorkerDeploymentVersionRef {
                    deployment_name: "orders".into(),
                    build_id: "green".into(),
                }),
                ..Default::default()
            });
            store
                .commit_transition(item.next_state.run_key, item, WriteFence::Unfenced)
                .await
                .unwrap();
        }
        let stats = runtime
            .task_queue_stats_by_version(&queue, true)
            .await
            .unwrap();
        assert_eq!(stats["orders:blue"][&3].count, 14);
        assert_eq!(stats["orders:green"][&3].count, 6);
        assert_eq!(stats["orders:green"][&2].count, 2);
        assert_eq!(aggregate_priority_stats(&stats[""]).count, 0);
        stop(&runtime).await;
    }
}
