//! The reads that a client's call begins with, after a schema change. DSQL
//! refuses the first statement of every session that hasn't met the change, and
//! a client would see INTERNAL once for each connection of the pool.

use std::{
    fmt::{Debug, Display},
    num::NonZeroU32,
};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_chasm::ExecutionKey;
use tokeira_types::{
    ControllerInstanceKey, DeploymentId, ExecutionRef, NamespaceId, RequestId, RunId, RunKey,
    ShardId, TaskQueueName, WorkflowId,
};
use uuid::Uuid;

use super::control_permit_tests::{Fault, scripted_store};
use crate::{
    ActivityDiscoveryRange, BuildId, ChasmNodeRepository, DeploymentKey, DeploymentName,
    NamespaceRepository, RunRepository, StoredTaskQueueConfigKey, StoredTaskQueueConfigKind,
    TaskQueueConfigRepository, WorkerComputeRepository, WorkerDeploymentRepository,
    WorkerDeploymentVersionKey, WorkerTaskProvenanceStore, WorkflowDiscoveryRange,
    WorkflowDispatchRouting,
    dsql::{DsqlNamespaceRepository, DsqlStore},
    metrics::{DSQL_OCC_CONFLICT_TOTAL, DSQL_RETRY_TOTAL},
};

const READS: [&str; 37] = [
    "resolve_execution by run",
    "resolve_execution",
    "find_latest_run",
    "lookup_run by run",
    "lookup_run",
    "list_runs_for_namespace",
    "load_run",
    "load_run_with_stats",
    "history_event_sequence",
    "read_history_event",
    "read_history_batch",
    "read_history",
    "read_attributed_history",
    "lookup_request_dedupe",
    "read_transition_audit",
    "find_run_preparation",
    "get_workflow_rule",
    "list_workflow_rules",
    "has_open_pinned_workflows",
    "list_workflow_dispatch_page",
    "list_workflow_dispatch_for_home",
    "list_activity_dispatch_page",
    "load_namespace",
    "load_namespace_by_id",
    "list_namespaces",
    "load_task_queue_config",
    "list_all_task_queue_configs",
    "load_deployment",
    "count_deployments",
    "list_deployments",
    "list_all_for_namespace",
    "worker task provenance",
    "chasm current_run",
    "chasm load_execution",
    "chasm load_subtree",
    "load_controller",
    "load_provider_checks",
];

fn show<T: Debug, E: Display>(answer: Result<T, E>) -> String {
    match answer {
        Ok(value) => format!("{value:?}"),
        Err(error) => format!("error: {error:#}"),
    }
}

/// What the read called `name` answers on a server without a row.
async fn read(name: &str, store: &DsqlStore) -> String {
    let repo = store.run_repository();
    let namespaces = DsqlNamespaceRepository::new(
        store.connection_director_arc(),
        crate::SharedFormsHandle::new(crate::SharedForms::Current),
    );
    let queue_configs = store.task_queue_config_repository();
    let deployments = store.worker_deployment_repository();
    let nodes = store.chasm_node_repository();
    let compute = store.worker_compute_repository();
    let namespace_id = NamespaceId(Uuid::from_u128(1));
    let workflow_id = WorkflowId("workflow".to_owned());
    let run_id = RunId(Uuid::from_u128(2));
    let run = RunKey::derive(namespace_id, &workflow_id, run_id);
    let execution = |run_id| ExecutionRef {
        namespace_id,
        workflow_id: workflow_id.clone(),
        run_id,
    };
    let queue_name = TaskQueueName("queue".to_owned());
    let deployment = DeploymentKey {
        namespace_id,
        deployment_name: DeploymentName("deployment".to_owned()),
    };
    let node = ExecutionKey {
        namespace_id: namespace_id.0.to_string(),
        business_id: workflow_id.0.clone(),
        run_id: run_id.0.to_string(),
    };
    let limit = NonZeroU32::MIN;
    match name {
        "resolve_execution by run" => show(repo.resolve_execution(&execution(Some(run_id))).await),
        "resolve_execution" => show(repo.resolve_execution(&execution(None)).await),
        "find_latest_run" => show(repo.find_latest_run(namespace_id, &workflow_id).await),
        "lookup_run by run" => show(
            repo.lookup_run(namespace_id, &workflow_id, Some(run_id))
                .await,
        ),
        "lookup_run" => show(repo.lookup_run(namespace_id, &workflow_id, None).await),
        "list_runs_for_namespace" => show(repo.list_runs_for_namespace(namespace_id).await),
        "load_run" => show(repo.load_run(run).await),
        "load_run_with_stats" => show(repo.load_run_with_stats(run).await),
        "history_event_sequence" => show(repo.history_event_sequence(run, 1).await),
        "read_history_event" => show(repo.read_history_event(run, 1).await),
        "read_history_batch" => show(repo.read_history_batch(run, 1).await),
        "read_history" => show(repo.read_history(run, 0, 1).await),
        "read_attributed_history" => show(repo.read_attributed_history(run, 0, 1).await),
        "lookup_request_dedupe" => show(
            repo.lookup_request_dedupe(&execution(None), &RequestId("request".to_owned()))
                .await,
        ),
        "read_transition_audit" => show(repo.read_transition_audit(run).await),
        "find_run_preparation" => show(repo.find_run_preparation("reset").await),
        "get_workflow_rule" => show(repo.get_workflow_rule(namespace_id, "rule").await),
        "list_workflow_rules" => show(repo.list_workflow_rules(namespace_id).await),
        "has_open_pinned_workflows" => {
            let version = WorkerDeploymentVersionKey {
                deployment_name: deployment.deployment_name,
                build_id: BuildId("build".to_owned()),
            };
            show(repo.has_open_pinned_workflows(namespace_id, &version).await)
        }
        "list_workflow_dispatch_page" => {
            let range = WorkflowDiscoveryRange {
                namespace_id,
                queue_name,
                routing: WorkflowDispatchRouting::Live,
            };
            show(repo.list_workflow_dispatch_page(&range, None, limit).await)
        }
        "list_workflow_dispatch_for_home" => show(
            repo.list_workflow_dispatch_for_home(ShardId(0), None, limit)
                .await,
        ),
        "list_activity_dispatch_page" => {
            let range = ActivityDiscoveryRange {
                namespace_id,
                queue_name,
            };
            let now = time::OffsetDateTime::UNIX_EPOCH;
            show(
                repo.list_activity_dispatch_page(&range, now, None, limit)
                    .await,
            )
        }
        "load_namespace" => show(namespaces.load_namespace("default").await),
        "load_namespace_by_id" => show(namespaces.load_namespace_by_id(namespace_id).await),
        "list_namespaces" => show(namespaces.list_namespaces().await),
        "load_task_queue_config" => {
            let key = StoredTaskQueueConfigKey {
                namespace_id,
                task_queue: queue_name,
                kind: StoredTaskQueueConfigKind::Workflow,
            };
            show(queue_configs.load_task_queue_config(&key).await)
        }
        "list_all_task_queue_configs" => show(queue_configs.list_all_task_queue_configs().await),
        "load_deployment" => show(deployments.load_deployment(&deployment).await),
        "count_deployments" => show(deployments.count_deployments(namespace_id, 1).await),
        "list_deployments" => show(deployments.list_deployments(namespace_id, None, 1).await),
        "list_all_for_namespace" => show(deployments.list_all_for_namespace(namespace_id).await),
        "worker task provenance" => show(store.worker_task_provenance_store().get([7; 32]).await),
        "chasm current_run" => show(
            nodes
                .current_run(&node.namespace_id, 1, &node.business_id)
                .await,
        ),
        "chasm load_execution" => show(nodes.load_execution(&node).await),
        "chasm load_subtree" => show(nodes.load_subtree(&node, b"").await),
        "load_controller" => {
            let key = ControllerInstanceKey {
                namespace_id,
                deployment_name: DeploymentId("deployment".to_owned()),
                build_id: tokeira_types::BuildId("build".to_owned()),
            };
            show(compute.load_controller(&key).await)
        }
        "load_provider_checks" => show(compute.load_provider_checks(&deployment, &["build"]).await),
        other => panic!("no read called {other}"),
    }
}

#[tokio::test]
async fn a_refused_read_runs_again_on_its_connection() {
    let (undisturbed, _) = scripted_store(Fault::SchemaChanges(0)).await;
    let mut failed = Vec::new();
    for name in READS {
        let (store, script) = scripted_store(Fault::SchemaChanges(1)).await;
        let answer = read(name, &store).await;
        // Another connection would have refused the second try as well.
        if answer != read(name, &undisturbed).await || script.refused() != 1 {
            failed.push((name, answer, script.refused()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_read_that_is_always_refused_ends_after_five_tries() {
    let mut failed = Vec::new();
    for name in READS {
        let (store, script) = scripted_store(Fault::SchemaChanges(u32::MAX)).await;
        let answer = read(name, &store).await;
        if !answer.contains("OC001") || script.refused() != 5 {
            failed.push((name, answer, script.refused()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// A repeat hides the refusal from the client, so the counters have to show it.
#[tokio::test]
async fn refused_reads_are_counted() {
    for (changes, refusals, ending) in [
        (0, None, None),
        (1, Some(1), Some("success")),
        (u32::MAX, Some(5), Some("exhausted")),
    ] {
        let (store, _) = scripted_store(Fault::SchemaChanges(changes)).await;
        let recorder = DebuggingRecorder::new();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        read("load_run", &store).await;
        let snapshot = recorder.snapshotter().snapshot().into_vec();
        let of_reads = |name| {
            snapshot.iter().find_map(|(key, _, _, value)| {
                let mut labels = key.key().labels();
                (key.key().name() == name
                    && labels.any(|label| (label.key(), label.value()) == ("operation", "read")))
                .then_some((key.key(), value))
            })
        };
        assert_eq!(
            of_reads(DSQL_OCC_CONFLICT_TOTAL).map(|(_, value)| value),
            refusals.map(DebugValue::Counter).as_ref()
        );
        let outcome = of_reads(DSQL_RETRY_TOTAL).and_then(|(key, _)| {
            let mut labels = key.labels();
            labels.find(|label| label.key() == "outcome")
        });
        assert_eq!(outcome.map(|label| label.value()), ending);
    }
}
