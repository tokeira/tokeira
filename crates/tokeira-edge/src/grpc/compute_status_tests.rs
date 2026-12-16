//! Compare public deployment summaries to the last successful status write.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_runtime::{
    ComputeConfigScalingGroupUpdate, CreateDeployment, CreateVersion, DeploymentRegistry,
    InMemoryNexusEndpointStore, ListDeployments, NexusEndpointRegistry, NexusEndpointSpec,
    NexusEndpointSpecTarget, NexusEndpointStore, RegistryError, UpdateComputeConfig,
    ValidateComputeConfig, WorkerComputeNamespace, WorkerComputeReconciler, WorkerRegistry,
};
use tokeira_storage::{
    BuildId, ComputeConfigScalingGroup, ComputeProvider, ComputeScaler, DeploymentKey,
    DeploymentName, DeploymentTaskQueueType, InMemoryStore, InMemoryWorkerComputeRepository,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokeira_types::{IncarnationId, NamespaceId};

use super::{
    to_proto_timestamp, worker_deployment_info_from_edge, worker_deployment_summary_from_edge,
};

#[derive(Debug)]
struct ManualClock(Mutex<OffsetDateTime>);

impl Clock for ManualClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().unwrap()
    }
}

#[derive(Debug, Default)]
struct FailWrite(AtomicBool);

#[async_trait::async_trait]
impl StoreHook for FailWrite {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "record_provider_check" && self.0.load(Ordering::Relaxed) {
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
        } else {
            StoreDecision::Apply
        }
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Group {
    remote: bool,
    rate: bool,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Store([Group; 2], bool),
    Remove,
    Endpoint(bool),
    Advance(i64),
    Sweep,
    FailedWrite,
    Validate,
}

const KEYS: [&str; 2] = ["alpha", "beta"];

fn failure(groups: [Group; 2], registered: bool) -> String {
    for (key, group) in KEYS.into_iter().zip(groups) {
        if !group.remote {
            return format!("{key}: Could not instantiate compute provider with type 'aws-lambda'");
        }
        if !registered {
            return format!(
                "{key}: cannot connect to the compute provider: Nexus endpoint 'capacity' is not registered"
            );
        }
        if group.rate {
            return format!(
                "{key}: Could not instantiate scaling algorithm with type 'rate-based'"
            );
        }
    }
    String::new()
}

async fn exercise(operations: Vec<Op>) {
    let clock = Arc::new(ManualClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
    let deployments = Arc::new(InMemoryStore::default());
    let fault = Arc::new(FailWrite::default());
    let controllers = Arc::new(HookedRepository::new(
        Arc::new(InMemoryWorkerComputeRepository::default().with_clock(clock.clone())),
        fault.clone(),
    ));
    let endpoints = Arc::new(InMemoryNexusEndpointStore::new());
    let reconciler = WorkerComputeReconciler::new(
        deployments.clone(),
        controllers,
        NexusEndpointRegistry::new(endpoints.clone()),
        IncarnationId::new(),
    );
    let registry =
        DeploymentRegistry::with_clock(deployments, WorkerRegistry::default(), clock.clone());
    registry.set_worker_compute_reconciler(reconciler.clone());
    let namespace_id = NamespaceId::new();
    let ns = WorkerComputeNamespace {
        namespace_id,
        name: "default".into(),
    };
    let deployment_name = DeploymentName("workers".into());
    let build_id = BuildId("build".into());
    registry
        .create_deployment(CreateDeployment {
            namespace_id,
            deployment_name: deployment_name.clone(),
            request_id: "one".into(),
            identity: "operator".into(),
        })
        .await
        .unwrap();
    registry
        .create_version(CreateVersion {
            namespace_id,
            deployment_name: deployment_name.clone(),
            build_id: build_id.clone(),
            compute_config: Default::default(),
            request_id: "two".into(),
            identity: "operator".into(),
        })
        .await
        .unwrap();

    let mut configured = None;
    let mut removed = false;
    let mut registered = None::<String>;
    let mut last: Option<([Group; 2], OffsetDateTime, String)> = None;
    for (index, op) in operations.into_iter().enumerate() {
        let now = clock.now();
        match op {
            Op::Store(..) | Op::Remove => {
                let mut cmd = UpdateComputeConfig {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: Some(build_id.clone()),
                    updates: Default::default(),
                    removals: Default::default(),
                    request_id: format!("update-{index}"),
                    identity: "operator".into(),
                };
                if let Op::Store(groups, reverse) = op {
                    configured = Some(groups);
                    for i in if reverse { [1, 0] } else { [0, 1] } {
                        let group = groups[i];
                        let ty = [
                            DeploymentTaskQueueType::Activity,
                            DeploymentTaskQueueType::Workflow,
                        ][i];
                        cmd.updates.insert(
                            KEYS[i].into(),
                            ComputeConfigScalingGroupUpdate {
                                scaling_group: ComputeConfigScalingGroup {
                                    task_queue_types: vec![ty],
                                    provider: Some(ComputeProvider {
                                        provider_type: "aws-lambda".into(),
                                        nexus_endpoint: if group.remote {
                                            "capacity".into()
                                        } else {
                                            String::new()
                                        },
                                        details: None,
                                    }),
                                    scaler: Some(ComputeScaler {
                                        scaler_type: if group.rate {
                                            "rate-based".into()
                                        } else {
                                            "no-sync".into()
                                        },
                                        details: None,
                                    }),
                                },
                                update_mask: vec!["provider".into(), "scaler".into()],
                            },
                        );
                    }
                } else {
                    removed = true;
                    configured = None;
                    cmd.removals = KEYS.map(String::from).into();
                }
                registry.update_compute_config(cmd).await.unwrap();
            }
            Op::Endpoint(enabled) => {
                if enabled && registered.is_none() {
                    registered = Some(
                        endpoints
                            .create(
                                NexusEndpointSpec {
                                    name: "capacity".into(),
                                    description: vec![],
                                    target: NexusEndpointSpecTarget::External {
                                        url: "https://provider.example".into(),
                                    },
                                },
                                0,
                            )
                            .unwrap()
                            .id,
                    );
                } else if !enabled && let Some(id) = registered.take() {
                    endpoints.delete(&id).unwrap();
                }
            }
            Op::Advance(seconds) => *clock.0.lock().unwrap() += Duration::seconds(seconds),
            Op::Sweep | Op::FailedWrite | Op::Validate => {
                let explicit = matches!(op, Op::Validate);
                let fail = matches!(op, Op::FailedWrite);
                let due = configured.is_some_and(|groups| {
                    explicit
                        || removed
                        || last.as_ref().is_none_or(|(previous, at, _)| {
                            groups != *previous || now - *at >= Duration::hours(6)
                        })
                });
                if due && !fail {
                    removed = false;
                    let groups = configured.unwrap();
                    last = Some((groups, now, failure(groups, registered.is_some())));
                }
                if explicit {
                    let result = registry
                        .validate_compute_config(ValidateComputeConfig {
                            namespace_id,
                            namespace_name: ns.name.clone(),
                            deployment_name: deployment_name.clone(),
                            build_id: Some(build_id.clone()),
                            updates: Default::default(),
                            removals: Default::default(),
                            identity: "operator".into(),
                        })
                        .await;
                    if configured.is_none()
                        || last
                            .as_ref()
                            .is_some_and(|(_, _, message)| !message.is_empty())
                    {
                        assert!(matches!(result, Err(RegistryError::InvalidArgument(_))));
                    } else {
                        result.unwrap();
                    }
                } else {
                    fault.0.store(fail, Ordering::Relaxed);
                    let result = reconciler.reconcile_namespace(&ns, now).await;
                    fault.0.store(false, Ordering::Relaxed);
                    assert_eq!(result.is_err(), due && fail);
                }
            }
        }
        let view = registry
            .describe_deployment(DeploymentKey {
                namespace_id,
                deployment_name: deployment_name.clone(),
            })
            .await
            .unwrap();
        let page = registry
            .list_deployments(ListDeployments {
                namespace_id,
                page_size: 1,
                next_page_token: String::new(),
            })
            .await
            .unwrap();
        let described = worker_deployment_info_from_edge(&view);
        let listed = worker_deployment_summary_from_edge(&page.deployments[0]);
        for summary in [
            &described.version_summaries[0],
            listed.latest_version_summary.as_ref().unwrap(),
        ] {
            let actual = summary.compute_status.as_ref().map(|status| {
                let result = status.provider_validation.as_ref().unwrap();
                (result.last_check_time, result.error_message.as_str())
            });
            assert_eq!(
                actual,
                last.as_ref()
                    .map(|(_, at, err)| (Some(to_proto_timestamp(*at)), err.as_str())),
                "after {op:?}"
            );
        }
    }
}

#[tokio::test]
async fn summary_distinguishes_absent_success_failure_and_failed_write() {
    let group = Group {
        remote: true,
        rate: false,
    };
    in_task(
        TaskKey::root("summary"),
        exercise(vec![
            Op::Store([group; 2], true),
            Op::Endpoint(true),
            Op::Sweep,
            Op::Endpoint(false),
            Op::Advance(21600),
            Op::FailedWrite,
            Op::Sweep,
            Op::Remove,
            Op::Endpoint(true),
            Op::Store([group; 2], false),
            Op::Sweep,
        ]),
    )
    .await;
}

proptest! {
    // Feature: v132-worker-deployments, Property 11: compute status
    // Only a committed check can replace the time and message on either summary.
    #[test]
    fn compute_status_matches_last_recorded_check(ops in prop::collection::vec(
        prop_oneof![
            4 => (any::<[(bool,bool);2]>(),any::<bool>()).prop_map(|(pairs,rev)| Op::Store(pairs.map(|(remote,rate)| Group {remote,rate}),rev)),
            1 => Just(Op::Remove),
            2 => any::<bool>().prop_map(Op::Endpoint),
            2 => (1_i64..43_200).prop_map(Op::Advance),
            3 => Just(Op::Sweep),
            1 => Just(Op::FailedWrite),
            2 => Just(Op::Validate),
        ],1..32)) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(in_task(TaskKey::root("compute-status"), exercise(ops)));
    }
}
