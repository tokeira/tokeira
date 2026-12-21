//! Read-only task queue observations for queue and deployment describes.
//! A dispatch destination can change while work waits. Attribute the durable
//! backlog by pin before applying a ramp, independently of which worker polls.

use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

use anyhow::Result;
use tokeira_kernel::{LoadedRun, VersioningBehavior, WorkflowState};
use tokeira_storage::{
    ActivityDiscoveryRange, DeploymentTaskQueueType, RunRepository, StoredWorkerDeployment,
    VersionTaskQueue, WorkerDeploymentVersionKey, WorkflowDiscoveryRange, WorkflowDispatchRouting,
    derive_activity_dispatch, derive_workflow_dispatch,
};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, QueueKey, TaskKind, TaskQueueName, execution_home_bundle,
};

use super::{TokeiraRuntime, add_dispatch_stat};
use crate::{
    NexusQueueKey, PriorityBacklogStats, RegistryError, VersionView, aggregate_priority_stats,
    discovery::PAGE_SIZE, format_external_version_string, merge_priority_stats,
};

/// Priority bands keyed by the external deployment version. The empty key
/// holds the unversioned remainder after attribution.
pub type TaskQueueVersionStats = BTreeMap<String, PriorityBacklogStats>;

#[derive(Default)]
struct Versions {
    members: BTreeMap<String, QueueKey>,
    current: Option<String>,
    ramping: Option<String>,
    percentage: f32,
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

impl Versions {
    /// The versions that polled `queue`'s name for `task_queue_type`, and how
    /// that type's work is routed among them. The type is separate from the
    /// queue's kind because the kind has no Nexus.
    fn for_queue(
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        deployments: &[StoredWorkerDeployment],
    ) -> Self {
        let membership = VersionTaskQueue {
            name: crate::deployment_registry::task_queue_family_name(&queue.task_queue.0)
                .to_owned(),
            task_queue_type,
        };
        let mut versions = Self::default();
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
        if let Some(config) = crate::deployment_registry::queue_routing(deployments, &membership) {
            versions.current = config.current_version.as_ref().map(version_id);
            versions.ramping = config.ramping_version.as_ref().map(version_id);
            versions.percentage = config.ramping_version_percentage;
        }
        versions
    }

    fn attribute(&self, stats: &mut TaskQueueVersionStats) {
        if self.current.is_none() && self.ramping.is_none() {
            return;
        }
        let mut remainder = stats.remove("").unwrap_or_default();
        // Compute both shares from the same input. Rounding one and using
        // subtraction for the other would undercount one version on odd
        // bands (service/matching/task_queue_partition_manager.go:1396-1409,1453-1477,1750-1822 @ v1.32.0).
        let source = remainder.clone();
        for (target, ramping) in [(&self.current, false), (&self.ramping, true)] {
            let Some(target) = target else { continue };
            let share = unversioned_share(source.clone(), self.percentage, ramping);
            // Only the parts assigned to named targets leave the default
            // queue (service/matching/task_queue_partition_manager.go:1850-1863 @ v1.32.0).
            for (key, band) in &share {
                let remaining = remainder
                    .get_mut(key)
                    .expect("share is a subset of source bands");
                remaining.count = remaining.count.saturating_sub(band.count);
                remaining.add_rate = (remaining.add_rate - band.add_rate).max(0.0);
                remaining.dispatch_rate = (remaining.dispatch_rate - band.dispatch_rate).max(0.0);
                if remaining.count == 0 {
                    remaining.oldest_age = Duration::ZERO;
                }
            }
            merge_priority_stats(stats.entry(target.clone()).or_default(), share);
        }
        stats.insert(String::new(), remainder);
    }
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
        Ok(self.version_stats(queue, task_queue_type, &versions).await)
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
        let id = format_external_version_string(&view.deployment_name, &view.build_id);
        for membership in &mut view.task_queues {
            let task_queue_type = membership.task_queue.task_queue_type;
            let task_kind = match task_queue_type {
                DeploymentTaskQueueType::Activity => TaskKind::Activity,
                DeploymentTaskQueueType::Workflow | DeploymentTaskQueueType::Nexus => {
                    TaskKind::Workflow
                }
                DeploymentTaskQueueType::Unspecified => continue,
            };
            let queue = QueueKey {
                namespace_id,
                task_queue: TaskQueueName(membership.task_queue.name.clone()),
                task_kind,
                deployment: None,
                build_id: None,
            };
            let versions = Versions::for_queue(&queue, task_queue_type, &deployments);
            let bands = self
                .version_stats(&queue, task_queue_type, &versions)
                .await
                .remove(&id)
                .unwrap_or_default();
            membership.stats = Some(aggregate_priority_stats(&bands));
            membership.stats_by_priority_key = Some(bands);
        }
        Ok(())
    }

    async fn version_stats(
        &self,
        queue: &QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        versions: &Versions,
    ) -> TaskQueueVersionStats {
        let mut stats = if task_queue_type == DeploymentTaskQueueType::Nexus {
            self.nexus_stats(&versions.members).await
        } else {
            self.physical_stats(queue, &versions.members).await
        };
        versions.attribute(&mut stats);
        stats
    }

    // Nexus work goes straight to a waiting poller and is never stored, so its
    // queues have rates and no backlog
    // (service/matching/physical_task_queue_manager.go:617-624,663-705 @ v1.32.0).
    async fn nexus_stats(&self, members: &BTreeMap<String, QueueKey>) -> TaskQueueVersionStats {
        let queues = members.values().map(|member| NexusQueueKey {
            namespace_id: member.namespace_id,
            task_queue: member.task_queue.clone(),
            deployment: member.deployment.clone(),
            build_id: member.build_id.clone(),
        });
        let rates = self.nexus_task_broker.rates_by_priority(queues).await;
        members.keys().cloned().zip(rates).collect()
    }

    /// Observe one physical source before assigning any unversioned shares.
    pub async fn task_queue_backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> PriorityBacklogStats {
        let id = queue_id(queue);
        let members = BTreeMap::from([(id.clone(), queue.clone())]);
        self.physical_stats(queue, &members)
            .await
            .remove(&id)
            .unwrap_or_default()
    }

    async fn physical_stats(
        &self,
        queue: &QueueKey,
        members: &BTreeMap<String, QueueKey>,
    ) -> TaskQueueVersionStats {
        let mut stats = BTreeMap::new();
        let mut limited = Vec::new();
        for (id, member) in members {
            // Broker snapshots omit retained offers. Their dispatch rows
            // remain authoritative until start, even after handout.
            let bands = match queue.task_kind {
                TaskKind::Workflow => self.broker.backlog_stats_by_priority(member).await,
                TaskKind::Activity => {
                    let (bands, rate_limited) = self
                        .activity_broker
                        .volatile_backlog_stats_by_priority(member)
                        .await;
                    if rate_limited {
                        limited.push(id);
                    }
                    bands
                }
            };
            stats.insert(id.clone(), bands);
        }
        let result = match queue.task_kind {
            TaskKind::Workflow => self.workflow_stats(queue, members, &mut stats).await,
            TaskKind::Activity => self.activity_stats(queue, &mut stats).await,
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
                        let LoadedRun::Existing(state) =
                            self.repo.load_run(row.incarnation.run_key).await?
                        else {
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
                let LoadedRun::Existing(state) =
                    self.repo.load_run(row.incarnation.run_key).await?
                else {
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
        discovery::tests::home,
        runtime::{
            activity_backlog_tests::{activity_queue, fixture},
            discovery_tests::{runtime, stop},
        },
    };
    use proptest::prelude::*;
    use std::sync::Arc;
    use tokeira_kernel::{WorkerDeploymentVersionRef, state::WorkflowVersioningInfo};
    use tokeira_storage::{BuildId as StoredBuildId, DeploymentName, InMemoryStore, WriteFence};
    use tokeira_types::RunKey;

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
