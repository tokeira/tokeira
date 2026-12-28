//! The writes of a client's call whose statement DSQL refuses with "conflict,
//! try again", as it does once for each session after a schema change. The store
//! repeats the write, or it reports a conflict and its caller reads again.

use std::collections::{BTreeMap, BTreeSet};

use time::OffsetDateTime;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, ShardEpoch, TaskQueueName, WorkerTaskClass,
    WorkerTaskOrigin, WorkflowRuleRecord, WorkflowRuleTrigger,
};
use uuid::Uuid;

use super::control_permit_tests::{
    Answer, BYTEA, Fault, HOME_EPOCH, HOME_OWNER, INT8, TEXT, UUID, scripted_store,
};
use crate::{
    ChasmNodeRepository, ConflictToken, ConflictsExhausted, CurrentRun, DeploymentKey,
    DeploymentName, ExecutionHomeFence, ExpectedVersion, NamespaceRepository, NamespaceWriteError,
    NodePersistOutcome, NodeWrite, PairCommitResult, RunRepository, SharedForms, SharedFormsHandle,
    StoredNamespace, StoredWorkerDeployment, WorkerDeploymentRepository, WorkerTaskProvenance,
    WorkerTaskProvenanceError, WorkerTaskProvenanceStore, WriteFence,
    atomic_successors_test_support::{pair, start},
    dsql::{DsqlNamespaceRepository, DsqlStore},
    namespace::{encode_namespace_document, encode_namespace_for, tests::record},
};

/// The writes that the store repeats.
const REPEATED: [&str; 7] = [
    "create_workflow_rule",
    "delete_workflow_rule",
    "delete_namespace",
    "chasm delete_execution",
    "chasm forget_replaced_execution",
    "put provenance",
    "delete provenance",
];

/// The writes whose callers read again and repeat them after a conflict.
const REPORTED: [&str; 4] = [
    "put_deployment",
    "delete_deployment",
    "chasm persist_dirty",
    "chasm persist_new_execution",
];

/// What the write called `name` answers on a server without a row.
async fn write(name: &str, store: &DsqlStore) -> anyhow::Result<String> {
    let repo = store.run_repository();
    let deployments = store.worker_deployment_repository();
    let nodes = store.chasm_node_repository();
    let provenance = store.worker_task_provenance_store();
    let now = OffsetDateTime::UNIX_EPOCH;
    let namespace_id = NamespaceId(Uuid::from_u128(1));
    let deployment = DeploymentKey {
        namespace_id,
        deployment_name: DeploymentName("deployment".to_owned()),
    };
    let token = ConflictToken::from_generation(1);
    let run_id = Uuid::from_u128(2).to_string();
    let execution = ExecutionKey::new(namespace_id.0.to_string(), "activity", run_id.clone());
    let vt = VersionedTransition {
        namespace_failover_version: 1,
        transition_count: 1,
    };
    let batch = vec![NodeWrite {
        encoded_path: Vec::new(),
        node: ChasmNode {
            metadata: NodeMetadata::new(7, None, vt),
            data: Some(vec![1]),
        },
        expected: ExpectedVersion::Absent,
    }];
    Ok(match name {
        "create_workflow_rule" => {
            let rule = WorkflowRuleRecord {
                id: "rule".to_owned(),
                create_time: now,
                created_by_identity: String::new(),
                description: String::new(),
                trigger: WorkflowRuleTrigger::Unsupported,
                visibility_query: String::new(),
                actions: Vec::new(),
                expiration_time: None,
            };
            let created = repo.create_workflow_rule(namespace_id, rule, 10).await?;
            format!("{created:?}")
        }
        "delete_workflow_rule" => {
            let deleted = repo.delete_workflow_rule(namespace_id, "rule").await?;
            format!("{deleted:?}")
        }
        "delete_namespace" => {
            let forms = SharedFormsHandle::new(SharedForms::Current);
            let namespaces = DsqlNamespaceRepository::new(store.connection_director_arc(), forms);
            let record = StoredNamespace {
                namespace_id,
                ..record("namespace".to_owned())
            };
            format!("{:?}", namespaces.delete_namespace(&record).await?)
        }
        "chasm delete_execution" => {
            format!("{:?}", nodes.delete_execution(&execution, None).await?)
        }
        "chasm forget_replaced_execution" => {
            nodes.forget_replaced_execution(&execution, 7).await?;
            "forgotten".to_owned()
        }
        "put provenance" => {
            let record = WorkerTaskProvenance {
                token_digest: [7; 32],
                origin: WorkerTaskOrigin {
                    namespace_id,
                    normal_task_queue: TaskQueueName("queue".to_owned()),
                    task_class: WorkerTaskClass::Workflow,
                    deployment: DeploymentId("deployment".to_owned()),
                    build_id: BuildId("build".to_owned()),
                },
                expires_at: now,
                created_at: now,
            };
            format!("{:?}", provenance.put(record).await?)
        }
        "delete provenance" => format!("{:?}", provenance.delete([7; 32]).await?),
        "put_deployment" => {
            let record = StoredWorkerDeployment {
                namespace_id,
                name: deployment.deployment_name,
                create_time: now,
                queue_routing: Default::default(),
                routing_config: Default::default(),
                last_modifier_identity: String::new(),
                manager_identity: None,
                routing_config_update_state: Default::default(),
                versions: BTreeMap::new(),
                conflict_token: ConflictToken::default(),
                public_conflict_token: None,
                create_request_ids: BTreeSet::new(),
            };
            let answer = deployments.put_deployment(record, Some(token)).await?;
            format!("{answer:?}")
        }
        "delete_deployment" => {
            let answer = deployments.delete_deployment(&deployment, token).await?;
            format!("{answer:?}")
        }
        "chasm persist_dirty" => format!("{:?}", nodes.persist_dirty(&execution, batch).await?),
        "chasm persist_new_execution" => {
            let current = CurrentRun {
                run_id,
                request_id: "request".to_owned(),
                status: LifecycleState::Running,
                vt_epoch: vt,
            };
            let answer = nodes
                .persist_new_execution(&execution, 7, batch, current, None)
                .await?;
            format!("{answer:?}")
        }
        other => panic!("no write called {other}"),
    })
}

#[tokio::test]
async fn a_refused_write_runs_again() {
    let (undisturbed, _) = scripted_store(Fault::SchemaChanges(0)).await;
    let mut failed = Vec::new();
    for name in REPEATED {
        let expected = write(name, &undisturbed).await.unwrap();
        let (store, script) = scripted_store(Fault::SchemaChanges(1)).await;
        let answer = write(name, &store).await;
        // The connection that was refused comes back first and has the new
        // catalog, so the second try is the last.
        if !matches!(&answer, Ok(answer) if *answer == expected) || script.refused() != 1 {
            failed.push((name, answer, script.refused()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_write_that_is_always_refused_ends_after_five_tries_and_says_so() {
    let mut failed = Vec::new();
    for name in REPEATED {
        let (store, script) = scripted_store(Fault::SchemaChanges(u32::MAX)).await;
        let error = write(name, &store).await.unwrap_err();
        // The provenance of a task has an error of its own for a store that
        // can't answer, and the edge maps that one already.
        let unavailable = matches!(
            error.downcast_ref(),
            Some(WorkerTaskProvenanceError::Unavailable { .. })
        );
        if !(unavailable || ConflictsExhausted::in_chain(&error)) || script.refused() != 5 {
            failed.push((name, error, script.refused()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_refused_write_that_its_caller_repeats_reports_a_conflict() {
    let mut failed = Vec::new();
    for name in REPORTED {
        let (store, _) = scripted_store(Fault::SchemaChanges(1)).await;
        let answers = [write(name, &store).await, write(name, &store).await];
        let conflicts = answers
            .each_ref()
            .map(|answer| answer.as_ref().map(|answer| answer.starts_with("Conflict")));
        if !matches!(conflicts, [Ok(true), Ok(false)]) {
            failed.push((name, answers));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// Another node can replace the record after the read that found it as expected. So the
/// removal itself names the row as it was read, down to the bytes, which can be those of
/// the release before.
#[tokio::test]
async fn a_namespace_that_is_replaced_after_its_read_stays() {
    const REMOVAL: &str =
        "DELETE FROM namespace WHERE namespace_id = $1 AND revision = $2 AND record_data = $3";
    let namespace = record("namespace".to_owned());
    let data = encode_namespace_for(SharedForms::Previous, &namespace, None).unwrap();
    assert_ne!(data, encode_namespace_document(&namespace).unwrap());
    let id = namespace.namespace_id.0.as_bytes().to_vec();
    let revision = i64::try_from(namespace.revision).unwrap();
    let revision = revision.to_be_bytes().to_vec();
    let name = namespace.name.clone().into_bytes();
    let row = [&id, &name, &revision, &data].map(|column| Some(column.clone()));
    let answers = vec![
        Answer {
            statement: "SELECT namespace_id, name, revision, record_data FROM namespace",
            columns: &[
                ("namespace_id", UUID),
                ("name", TEXT),
                ("revision", INT8),
                ("record_data", BYTEA),
            ],
            rows: Some(vec![row.to_vec()]),
        },
        Answer {
            statement: REMOVAL,
            columns: &[],
            rows: Some(Vec::new()),
        },
    ];
    let (store, script) = scripted_store(Fault::Answers(answers)).await;
    let forms = SharedFormsHandle::new(SharedForms::Current);
    let namespaces = DsqlNamespaceRepository::new(store.connection_director_arc(), forms);
    let removed = namespaces.delete_namespace(&namespace).await;
    assert_eq!(
        script.deletes(),
        [(REMOVAL.to_owned(), vec![id, revision, data])]
    );
    let refused = removed.unwrap_err();
    assert_eq!(
        refused.downcast_ref(),
        Some(&NamespaceWriteError::Conflict),
        "{refused:#}"
    );
}

/// A transition that commits after the deletion's snapshot refuses the deletion's
/// commit. The caller published the deletion at the root's version, so repeating the
/// deletes alone would remove a state that is newer than the published deletion.
#[tokio::test]
async fn a_deletion_refused_at_its_commit_reads_the_root_again() {
    let (store, script) = scripted_store(Fault::SchemaConflict("COMMIT")).await;
    let nodes = store.chasm_node_repository();
    let key = ExecutionKey::new(
        Uuid::from_u128(1).to_string(),
        "activity",
        Uuid::from_u128(2).to_string(),
    );
    let read = VersionedTransition::new(1, 1);
    let outcome = nodes.delete_execution(&key, Some(read)).await.unwrap();
    let NodePersistOutcome::Conflict { reason } = outcome else {
        panic!("it deleted a root that had moved on: {outcome:?}");
    };
    assert!(reason.contains("transition_count: 2"), "{reason}");
    script.check_failed_transactions(&["BEGIN", "node_root", "refused", "BEGIN", "node_root"]);
}

/// The transaction of a run's close and its successor's start can be refused
/// before its first statement.
#[tokio::test]
async fn a_pair_whose_begin_conflicts_reports_the_conflict() {
    let (store, script) = scripted_store(Fault::SchemaConflict("BEGIN")).await;
    let repo = store.run_repository();
    let state = start().next_state;
    let (closing, successor) = pair(&state, 0, Default::default(), Default::default(), None);
    let home = tokeira_types::execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        repo.shard_count,
    );
    let fence = WriteFence::Lease(ExecutionHomeFence {
        home,
        owner: HOME_OWNER.to_owned(),
        epoch: ShardEpoch(HOME_EPOCH.unsigned_abs()),
    });
    let successor_run = successor.next_state.run_key;
    let result = repo
        .commit_transition_pair(state.run_key, closing, successor_run, successor, fence)
        .await;
    assert!(
        matches!(result, Ok(PairCommitResult::Conflict { .. })),
        "{result:?}"
    );
    script.check_failed_transactions(&["refused"]);
}
