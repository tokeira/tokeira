//! Each node gets separate targets so a successful call cannot turn another
//! node's attempt into a no-op, a replay or a validation failure.

use tokeira_proto::{
    common,
    enums::NamespaceState,
    operatorservice::operator_service_client::OperatorServiceClient,
    public::temporal::api::{
        compute::v1 as compute, deployment::v1 as deployment, namespace::v1 as namespace,
    },
    workflowservice::{self as api, workflow_service_client::WorkflowServiceClient},
};
use tokeira_storage::{
    BuildId, DeploymentCasResult, DeploymentKey, DeploymentName, DeploymentTaskQueueType,
    NamespaceRepository, VersionTaskQueue, WorkerDeploymentRepository,
};
use tokeira_types::DEFAULT_NAMESPACE_ID;
use tonic::{Code, Status, transport::Channel};

use super::{NewNode, Upgrade};
use crate::namespace_tests::{attribute_removal, delayed_activity, paid_attribute};

fn version(node: &NewNode, build: &str) -> deployment::WorkerDeploymentVersion {
    deployment::WorkerDeploymentVersion {
        deployment_name: node.name.clone(),
        build_id: build.into(),
    }
}

fn binary() -> common::Payload {
    common::Payload {
        metadata: [("codec".into(), vec![0xff])].into(),
        ..Default::default()
    }
}

fn scaling() -> compute::ComputeConfigScalingGroup {
    compute::ComputeConfigScalingGroup {
        provider: Some(compute::ComputeProvider {
            r#type: "aws-lambda".into(),
            details: Some(binary()),
            ..Default::default()
        }),
        scaler: Some(compute::ComputeScaler {
            r#type: "no-sync".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn ramp(
    node: &NewNode,
    build: &str,
    percentage: f32,
) -> api::SetWorkerDeploymentRampingVersionRequest {
    api::SetWorkerDeploymentRampingVersionRequest {
        namespace: "default".into(),
        deployment_name: node.name.clone(),
        build_id: build.into(),
        percentage,
        ignore_missing_task_queues: true,
        allow_no_pollers: true,
        ..Default::default()
    }
}

impl Upgrade {
    async fn prepare_calls(
        &self,
        node: &NewNode,
        client: &mut WorkflowServiceClient<Channel>,
        operator: &mut OperatorServiceClient<Channel>,
    ) {
        for prefix in ["retire", "delete"] {
            client
                .register_namespace(api::RegisterNamespaceRequest {
                    namespace: format!("{prefix}-{}", node.name),
                    workflow_execution_retention_period: Some(prost_types::Duration {
                        seconds: 86_400,
                        nanos: 0,
                    }),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        operator
            .add_search_attributes(paid_attribute())
            .await
            .unwrap();
        let mut activity = delayed_activity();
        activity.start_delay = None;
        activity.activity_id = format!("ordinary-{}", node.name);
        activity.request_id = activity.activity_id.clone();
        client.start_activity_execution(activity).await.unwrap();
        client
            .create_worker_deployment(api::CreateWorkerDeploymentRequest {
                namespace: "default".into(),
                deployment_name: node.name.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        for build in ["a", "b"] {
            client
                .create_worker_deployment_version(api::CreateWorkerDeploymentVersionRequest {
                    namespace: "default".into(),
                    deployment_version: Some(version(node, build)),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        client
            .set_worker_deployment_current_version(api::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: node.name.clone(),
                build_id: "a".into(),
                ignore_missing_task_queues: true,
                allow_no_pollers: true,
                ..Default::default()
            })
            .await
            .unwrap();
        client
            .set_worker_deployment_ramping_version(ramp(node, "", 10.0))
            .await
            .unwrap();

        // A poll for just the current version leaves a queue whose share of
        // unversioned workers would survive a ramp to b.
        let key = DeploymentKey {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName(node.name.clone()),
        };
        let mut stored = node.store.load_deployment(&key).await.unwrap().unwrap();
        let token = stored.conflict_token;
        stored
            .versions
            .get_mut(&BuildId("a".into()))
            .unwrap()
            .polled_task_queues
            .insert(VersionTaskQueue {
                name: "reports".into(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
        let result = node
            .store
            .put_deployment(stored, Some(token))
            .await
            .unwrap();
        assert!(matches!(result, DeploymentCasResult::Applied { .. }));
    }

    pub(super) async fn calls(&self, index: usize, allowed: bool) {
        let node = &self.fleet.new[index];
        let channel = self.fleet.channel(&node.endpoint());
        let mut client = WorkflowServiceClient::new(channel.clone());
        let mut operator = OperatorServiceClient::new(channel);
        let check = |what: &str, error: Option<Status>| {
            if allowed {
                assert!(error.is_none(), "{} {what}: {error:?}", node.name);
            } else {
                let status = error.unwrap_or_else(|| panic!("{} accepted {what}", node.name));
                assert_eq!(status.code(), Code::Unavailable, "{what}: {status}");
                assert_eq!(
                    status.message(),
                    "the upgrade isn't finished, please retry later",
                    "{what}"
                );
            }
        };

        // Even a node that first sees the finished row at startup must
        // answer its first call without waiting for the periodic reader.
        let mut activity = delayed_activity();
        activity.activity_id = format!("delayed-{}", node.name);
        activity.request_id = activity.activity_id.clone();
        check(
            "delay",
            client.start_activity_execution(activity).await.err(),
        );

        let retire = format!("retire-{}", node.name);
        if node.store.load_namespace(&retire).await.unwrap().is_none() {
            self.prepare_calls(node, &mut client, &mut operator).await;
        }
        check(
            "remove",
            operator
                .remove_search_attributes(attribute_removal())
                .await
                .err(),
        );
        check(
            "ramp",
            client
                .set_worker_deployment_ramping_version(ramp(node, "b", 20.0))
                .await
                .err(),
        );
        check(
            "create",
            client
                .create_worker_deployment_version(api::CreateWorkerDeploymentVersionRequest {
                    namespace: "default".into(),
                    deployment_version: Some(version(node, "binary")),
                    compute_config: Some(compute::ComputeConfig {
                        scaling_groups: [("tasks".into(), scaling())].into(),
                    }),
                    request_id: format!("create-{}", node.name),
                    ..Default::default()
                })
                .await
                .err(),
        );
        check(
            "annotate",
            client
                .update_worker_deployment_version_metadata(
                    api::UpdateWorkerDeploymentVersionMetadataRequest {
                        namespace: "default".into(),
                        deployment_version: Some(version(node, "a")),
                        upsert_entries: [("note".into(), binary())].into(),
                        ..Default::default()
                    },
                )
                .await
                .err(),
        );
        check(
            "compute",
            client
                .update_worker_deployment_version_compute_config(
                    api::UpdateWorkerDeploymentVersionComputeConfigRequest {
                        namespace: "default".into(),
                        deployment_version: Some(version(node, "b")),
                        compute_config_scaling_groups: [(
                            "tasks".into(),
                            compute::ComputeConfigScalingGroupUpdate {
                                scaling_group: Some(scaling()),
                                update_mask: None,
                            },
                        )]
                        .into(),
                        request_id: format!("compute-{}", node.name),
                        ..Default::default()
                    },
                )
                .await
                .err(),
        );
        check(
            "delete",
            client
                .update_namespace(api::UpdateNamespaceRequest {
                    namespace: format!("delete-{}", node.name),
                    update_info: Some(namespace::UpdateNamespaceInfo {
                        state: NamespaceState::Deleted as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
                .err(),
        );
        check(
            "deprecate",
            client
                .deprecate_namespace(api::DeprecateNamespaceRequest {
                    namespace: retire,
                    ..Default::default()
                })
                .await
                .err(),
        );
    }

    pub(super) async fn all_calls(&self, allowed: bool) {
        for index in 0..self.fleet.new.len() {
            self.calls(index, allowed).await;
            if !allowed {
                self.old_reads().await;
            }
        }
    }
}
