//! Namespace persistence through the real service graph without socket listeners.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::manual::{ManualOptions, ManualStack, build_manual_stack_with_options};
use anyhow::Result;
use async_trait::async_trait;
use prost::Message;
use tokeira_kernel::{HistoryEventKind, WorkflowTaskFailedCause};
use tokeira_proto::{
    common,
    operatorservice::operator_service_server::OperatorService as _,
    public::temporal::api::{command::v1 as command, namespace::v1 as namespace},
    taskqueue,
    workflowservice::{self as api, workflow_service_server::WorkflowService as _},
};
use tokeira_runtime::test_clock::TestClock;
use tokeira_storage::{
    InMemoryStore, NamespaceRepository, RunRepository,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskIdentity, TaskKey,
    },
};
use tokeira_types::{NamespaceId, SeededIdentities};
use tonic::{Code, Request};

async fn node(
    store: &InMemoryStore,
    seed: u64,
    hook: Option<Arc<dyn StoreHook>>,
) -> Result<ManualStack> {
    build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(seed)),
        ManualOptions {
            store: Some(store.clone()),
            store_hook: hook,
            ..ManualOptions::default()
        },
    )
    .await
}

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one: the edge
/// refuses a task poll without a deadline.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(std::time::Duration::from_secs(70));
    request
}

fn describe(name: &str) -> Request<api::DescribeNamespaceRequest> {
    Request::new(api::DescribeNamespaceRequest {
        namespace: name.into(),
        ..Default::default()
    })
}

fn update(name: &str, key: &str) -> Request<api::UpdateNamespaceRequest> {
    Request::new(api::UpdateNamespaceRequest {
        namespace: name.into(),
        update_info: Some(namespace::UpdateNamespaceInfo {
            description: key.into(),
            data: BTreeMap::from([(key.into(), "value".into())]),
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn namespace_two_nodes_and_restart_share_persisted_metadata_and_execution_id() -> Result<()> {
    let store = InMemoryStore::default();
    let first = node(&store, 1, None).await?;
    let second = node(&store, 2, None).await?;
    let default = store.load_namespace("default").await?.unwrap();
    assert_eq!(default.revision, 1);
    first
        .workflow
        .register_namespace(Request::new(api::RegisterNamespaceRequest {
            namespace: "shared".into(),
            description: "description".into(),
            owner_email: "owner@example.test".into(),
            data: BTreeMap::from([("original".into(), "kept".into())]),
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 86_400,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await?;
    let registered = first
        .workflow
        .describe_namespace(describe("shared"))
        .await?
        .into_inner();
    let remote = second
        .workflow
        .describe_namespace(describe("shared"))
        .await?
        .into_inner();
    assert_eq!(registered, remote);
    let info = registered.namespace_info.unwrap();
    assert_eq!(info.description, "description");
    assert_eq!(info.owner_email, "owner@example.test");
    assert_eq!(info.data.get("original").map(String::as_str), Some("kept"));
    let listed = second
        .workflow
        .list_namespaces(Request::new(api::ListNamespacesRequest::default()))
        .await?
        .into_inner();
    assert!(
        listed
            .namespaces
            .iter()
            .any(|ns| ns.namespace_info.as_ref() == Some(&info))
    );
    let by_id = second
        .workflow
        .describe_namespace(Request::new(api::DescribeNamespaceRequest {
            id: info.id.clone(),
            ..Default::default()
        }))
        .await?
        .into_inner();
    assert_eq!(by_id.namespace_info, Some(info.clone()));
    second
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "shared".into(),
            workflow_id: "shared-workflow".into(),
            request_id: "start-shared".into(),
            workflow_type: Some(common::WorkflowType {
                name: "test".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await?;
    let id = NamespaceId(uuid::Uuid::parse_str(&info.id)?);
    assert_eq!(store.list_runs_for_namespace(id).await?.len(), 1);
    let updated = first
        .workflow
        .update_namespace(update("shared", "winner"))
        .await?
        .into_inner();
    assert_eq!(updated.namespace_info.as_ref().unwrap().data.len(), 2);
    assert_eq!(
        second
            .workflow
            .describe_namespace(describe("shared"))
            .await?
            .into_inner()
            .namespace_info,
        updated.namespace_info
    );
    first.tasks.cancel_and_join().await;
    second.tasks.cancel_and_join().await;
    let restarted = node(&store, 3, None).await?;
    assert_eq!(
        restarted
            .workflow
            .describe_namespace(describe("shared"))
            .await?
            .into_inner()
            .namespace_info,
        updated.namespace_info
    );
    assert_eq!(store.load_namespace("default").await?, Some(default));
    restarted.tasks.cancel_and_join().await;
    Ok(())
}

#[derive(Debug)]
struct ConcurrentUpdates {
    barrier: tokio::sync::Barrier,
    enabled: AtomicBool,
}

#[async_trait]
impl StoreHook for ConcurrentUpdates {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if self.enabled.load(Ordering::SeqCst)
            && call.repository == "NamespaceRepository"
            && call.method == "replace_namespace"
        {
            self.barrier.wait().await;
        }
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[tokio::test(start_paused = true)]
async fn namespace_same_revision_updates_return_one_unavailable_and_keep_winner_merge() -> Result<()>
{
    let store = InMemoryStore::default();
    let hook = Arc::new(ConcurrentUpdates {
        barrier: tokio::sync::Barrier::new(2),
        enabled: AtomicBool::new(false),
    });
    TaskIdentity::new(TaskKey::root("namespace-updates"))
        .scope(async {
            let stack = node(&store, 4, Some(hook.clone())).await?;
            stack
                .workflow
                .update_namespace(update("default", "original"))
                .await?;
            hook.enabled.store(true, Ordering::SeqCst);
            let (first, second) = tokio::join!(
                stack.workflow.update_namespace(update("default", "first")),
                stack.workflow.update_namespace(update("default", "second"))
            );
            let (winner, loser) = match (first, second) {
                (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
                (first, second) => {
                    panic!("expected one winner and one conflict: {first:?}, {second:?}")
                }
            };
            assert_eq!(loser.code(), Code::Unavailable);
            let winner = winner.into_inner().namespace_info.unwrap();
            assert_eq!(winner.data.len(), 2);
            assert_eq!(
                winner.data.get("original").map(String::as_str),
                Some("value")
            );
            assert_eq!(
                stack
                    .workflow
                    .describe_namespace(describe("default"))
                    .await?
                    .into_inner()
                    .namespace_info,
                Some(winner)
            );
            stack.tasks.cancel_and_join().await;
            Ok(())
        })
        .await
}

#[derive(Debug)]
struct FailEnumeration;

#[async_trait]
impl StoreHook for FailEnumeration {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.repository == "NamespaceRepository" && call.method == "list_namespaces" {
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
        } else {
            StoreDecision::Apply
        }
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[tokio::test(start_paused = true)]
async fn namespace_startup_refuses_failed_repository_enumeration() {
    TaskIdentity::new(TaskKey::root("namespace-startup"))
        .scope(async {
            let error = node(
                &InMemoryStore::default(),
                5,
                Some(Arc::new(FailEnumeration)),
            )
            .await
            .unwrap_err();
            assert!(format!("{error:#}").contains("failed to hydrate namespaces"));
        })
        .await;
}

async fn register(stack: &ManualStack, store: &InMemoryStore, name: &str) -> Result<NamespaceId> {
    stack
        .workflow
        .register_namespace(Request::new(api::RegisterNamespaceRequest {
            namespace: name.into(),
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 86_400,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await?;
    Ok(store.load_namespace(name).await?.unwrap().namespace_id)
}

async fn start(stack: &ManualStack, namespace: &str, workflow: &str) -> Result<()> {
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: namespace.into(),
            workflow_id: workflow.into(),
            request_id: format!("start-{namespace}-{workflow}"),
            workflow_type: Some(common::WorkflowType {
                name: "test".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await?;
    Ok(())
}

fn removal_deadline(record: &tokeira_storage::StoredNamespace) -> Option<time::OffsetDateTime> {
    record.deletion.and_then(|deletion| deletion.remove_after)
}

async fn deletion_progress(
    store: &InMemoryStore,
    id: NamespaceId,
) -> Result<tokeira_storage::StoredNamespace> {
    for _ in 0..10_000 {
        let record = store
            .load_namespace_by_id(id)
            .await?
            .expect("deletion delay retains record");
        if removal_deadline(&record).is_some() {
            return Ok(record);
        }
        tokio::task::yield_now().await;
    }
    anyhow::bail!("reclaim did not publish its removal deadline")
}

async fn removed(store: &InMemoryStore, id: NamespaceId) -> Result<()> {
    for _ in 0..10_000 {
        if store.load_namespace_by_id(id).await?.is_none() {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    anyhow::bail!("namespace was not removed")
}

async fn delete(stack: &ManualStack, name: &str, seconds: i64) -> Result<()> {
    stack
        .operator
        .delete_namespace(Request::new(
            tokeira_proto::operatorservice::DeleteNamespaceRequest {
                namespace: name.into(),
                namespace_delete_delay: Some(prost_types::Duration { seconds, nanos: 0 }),
                ..Default::default()
            },
        ))
        .await?;
    Ok(())
}

struct BackgroundNode(super::EmbeddedStack);

impl Drop for BackgroundNode {
    fn drop(&mut self) {
        self.0.background_cancel.cancel();
        self.0.engine_tasks.begin_shutdown();
        self.0.runtime_tasks.begin_shutdown();
    }
}

impl BackgroundNode {
    async fn stop(self) {
        self.0.background_cancel.cancel();
        self.0.engine_tasks.begin_shutdown();
        self.0.runtime_tasks.begin_shutdown();
        self.0.engine_tasks.join().await;
        self.0.runtime_tasks.join().await;
    }
}

async fn background_node(store: &InMemoryStore, clock: Arc<TestClock>) -> Result<BackgroundNode> {
    match super::build_in_memory_stack(
        super::StackTransport::Embedded,
        Arc::new(super::TokeiraConfig::default()),
        store.clone(),
        false,
        super::ChasmExtensions::default(),
        None,
        clock,
    )
    .await?
    {
        super::ConstructedStack::Embedded(stack) => Ok(BackgroundNode(stack)),
        _ => unreachable!("embedded transport"),
    }
}

#[tokio::test(start_paused = true)]
async fn namespace_registration_allocates_distinct_v4_ids_even_for_old_hash_collisions()
-> Result<()> {
    let store = InMemoryStore::default();
    let stack = node(&store, 20, None).await?;
    assert_eq!(
        tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
        "d8a94736-eddb-752d-6564-67652d6e7321"
    );
    assert_eq!(
        store.load_namespace("default").await?.unwrap().namespace_id,
        tokeira_types::DEFAULT_NAMESPACE_ID
    );
    let first = register(&stack, &store, "abcdefghijklmnopq").await?;
    let second = register(&stack, &store, "qbcdefghijklmnopa").await?;
    assert_eq!(first.0.get_version_num(), 4);
    assert_eq!(second.0.get_version_num(), 4);
    assert_ne!(first, second);
    start(&stack, "abcdefghijklmnopq", "same-workflow").await?;
    start(&stack, "qbcdefghijklmnopa", "same-workflow").await?;
    let first_runs = store.list_runs_for_namespace(first).await?;
    let second_runs = store.list_runs_for_namespace(second).await?;
    assert_eq!(first_runs.len(), 1);
    assert_eq!(second_runs.len(), 1);
    assert_ne!(first_runs, second_runs);
    stack.tasks.cancel_and_join().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_name_reuse_cannot_reclaim_the_new_namespaces_workflow() -> Result<()> {
    let store = InMemoryStore::default();
    let stack = node(&store, 21, None).await?;
    let old = register(&stack, &store, "reused").await?;
    start(&stack, "reused", "same-workflow").await?;
    delete(&stack, "reused", 30).await?;
    let new = register(&stack, &store, "reused").await?;
    assert_ne!(old, new);
    start(&stack, "reused", "same-workflow").await?;
    deletion_progress(&store, old).await?;
    assert!(store.list_runs_for_namespace(old).await?.is_empty());
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    removed(&store, old).await?;
    assert_eq!(store.list_runs_for_namespace(new).await?.len(), 1);
    stack.tasks.cancel_and_join().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_restart_during_delay_retains_the_committed_deadline() -> Result<()> {
    let clock = Arc::new(TestClock::new());
    let store = InMemoryStore::default();
    let stack = node(&store, 22, None).await?;
    let id = register(&stack, &store, "delayed").await?;
    start(&stack, "delayed", "workflow").await?;
    delete(&stack, "delayed", 30).await?;
    let marked = deletion_progress(&store, id).await?;
    assert!(store.list_runs_for_namespace(id).await?.is_empty());
    stack.tasks.cancel_and_join().await;
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let restarted = background_node(&store, clock).await?;
    assert_eq!(
        store.load_namespace_by_id(id).await?.unwrap().deletion,
        marked.deletion
    );
    tokio::time::advance(std::time::Duration::from_secs(19)).await;
    assert!(store.load_namespace_by_id(id).await?.is_some());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    removed(&store, id).await?;
    restarted.stop().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_two_stacks_resume_reclaim_without_touching_other_namespaces() -> Result<()> {
    let clock = Arc::new(TestClock::new());
    let store = InMemoryStore::default();
    let stack = node(&store, 23, None).await?;
    let id = register(&stack, &store, "interrupted").await?;
    start(&stack, "interrupted", "workflow").await?;
    start(&stack, "default", "workflow").await?;
    let mut marked = store.load_namespace_by_id(id).await?.unwrap();
    marked.name = "interrupted-deleted".into();
    marked.state = tokeira_storage::NamespaceState::Deleted;
    marked.deletion = Some(tokeira_storage::NamespaceDeletion {
        delay: time::Duration::seconds(30),
        remove_after: None,
    });
    store
        .replace_namespace(marked.clone(), marked.revision)
        .await?;
    stack.tasks.cancel_and_join().await;
    let first = background_node(&store, clock.clone()).await?;
    let second = background_node(&store, clock).await?;
    deletion_progress(&store, id).await?;
    assert!(store.list_runs_for_namespace(id).await?.is_empty());
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    removed(&store, id).await?;
    assert_eq!(
        store
            .list_runs_for_namespace(tokeira_types::DEFAULT_NAMESPACE_ID)
            .await?
            .len(),
        1
    );
    first.stop().await;
    second.stop().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_manual_startup_does_not_resume_a_deletion() -> Result<()> {
    let store = InMemoryStore::default();
    let stack = node(&store, 24, None).await?;
    let id = register(&stack, &store, "manual").await?;
    start(&stack, "manual", "workflow").await?;
    let mut marked = store.load_namespace_by_id(id).await?.unwrap();
    marked.state = tokeira_storage::NamespaceState::Deleted;
    marked.deletion = Some(tokeira_storage::NamespaceDeletion {
        delay: time::Duration::ZERO,
        remove_after: None,
    });
    let marked = store
        .replace_namespace(marked.clone(), marked.revision)
        .await?;
    stack.tasks.cancel_and_join().await;
    let restarted = node(&store, 25, None).await?;
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    assert_eq!(store.load_namespace_by_id(id).await?, Some(marked));
    assert_eq!(store.list_runs_for_namespace(id).await?.len(), 1);
    restarted.tasks.cancel_and_join().await;
    Ok(())
}

/// An update stores the deleted state and starts nothing: a restart with
/// background work leaves the namespace and its runs in place, and only a
/// `DeleteNamespace` reclaims them
/// (`service/frontend/namespace_handler.go:434-440`;
/// `service/worker/deletenamespace/workflow.go:140-188 @ v1.31.0`).
#[tokio::test(start_paused = true)]
async fn namespace_marked_deleted_by_an_update_keeps_its_runs_across_a_restart() -> Result<()> {
    let clock = Arc::new(TestClock::new());
    let store = InMemoryStore::default();
    let stack = node(&store, 40, None).await?;
    let id = register(&stack, &store, "marked").await?;
    start(&stack, "marked", "workflow").await?;
    stack
        .workflow
        .update_namespace(Request::new(api::UpdateNamespaceRequest {
            namespace: "marked".into(),
            update_info: Some(namespace::UpdateNamespaceInfo {
                state: tokeira_proto::enums::NamespaceState::Deleted as i32,
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await?;
    let marked = store.load_namespace_by_id(id).await?.unwrap();
    assert_eq!(marked.name, "marked");
    assert_eq!(marked.state, tokeira_storage::NamespaceState::Deleted);
    assert_eq!(marked.deletion, None);
    stack.tasks.cancel_and_join().await;

    let restarted = background_node(&store, clock).await?;
    tokio::time::advance(std::time::Duration::from_secs(3600)).await;
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(store.load_namespace_by_id(id).await?, Some(marked));
    assert_eq!(store.list_runs_for_namespace(id).await?.len(), 1);
    restarted.stop().await;

    // The delete renames it and reclaims its runs.
    let stack = node(&store, 41, None).await?;
    delete(&stack, "marked", 0).await?;
    let deleted = store
        .load_namespace_by_id(id)
        .await?
        .expect("the record outlives the delete call");
    assert!(deleted.name.starts_with("marked-deleted-"));
    assert!(deleted.deletion.is_some());
    deletion_progress(&store, id).await?;
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    removed(&store, id).await?;
    assert!(store.list_runs_for_namespace(id).await?.is_empty());
    stack.tasks.cancel_and_join().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_task_tokens_cross_nodes_and_reject_a_different_registered_namespace()
-> Result<()> {
    let store = InMemoryStore::default();
    let first = node(&store, 26, None).await?;
    let second = node(&store, 27, None).await?;
    let id = register(&first, &store, "tokens").await?;
    register(&first, &store, "other-tokens").await?;
    start(&second, "tokens", "workflow").await?;
    let task = second
        .workflow
        .poll_workflow_task_queue(worker_poll(api::PollWorkflowTaskQueueRequest {
            namespace: "tokens".into(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            identity: "worker".into(),
            ..Default::default()
        }))
        .await?
        .into_inner();
    assert!(!task.task_token.is_empty());
    assert_eq!(store.list_runs_for_namespace(id).await?.len(), 1);
    let error = first
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: "other-tokens".into(),
            task_token: task.task_token.clone(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    first
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: String::new(),
            task_token: task.task_token,
            ..Default::default()
        }))
        .await?;
    first.tasks.cancel_and_join().await;
    second.tasks.cancel_and_join().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_startup_preserves_an_existing_default_record_id() -> Result<()> {
    let store = InMemoryStore::default();
    let original = node(&store, 28, None).await?;
    let mut record = store.load_namespace("default").await?.unwrap();
    store.delete_namespace(record.namespace_id).await?;
    record.namespace_id = NamespaceId::new();
    record.description = "existing record".into();
    let record = store.create_namespace(record).await?;
    original.tasks.cancel_and_join().await;
    let restarted = node(&store, 29, None).await?;
    assert_eq!(store.load_namespace("default").await?, Some(record.clone()));
    start(&restarted, "default", "workflow").await?;
    assert_eq!(
        store
            .list_runs_for_namespace(record.namespace_id)
            .await?
            .len(),
        1
    );
    restarted.tasks.cancel_and_join().await;
    Ok(())
}

#[derive(Debug, Default)]
struct FailReclaimOnce {
    armed: AtomicBool,
    failed: tokio::sync::Notify,
}

#[async_trait]
impl StoreHook for FailReclaimOnce {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "list_runs_for_namespace" && self.armed.swap(false, Ordering::SeqCst) {
            self.failed.notify_one();
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
        } else {
            StoreDecision::Apply
        }
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[tokio::test(start_paused = true)]
async fn namespace_failed_reclaim_retries_before_starting_the_delete_delay() -> Result<()> {
    let store = InMemoryStore::default();
    let hook = Arc::new(FailReclaimOnce::default());
    TaskIdentity::new(TaskKey::root("namespace-reclaim-retry"))
        .scope(async {
            let stack = node(&store, 30, Some(hook.clone())).await?;
            let id = register(&stack, &store, "retry").await?;
            start(&stack, "retry", "workflow").await?;
            hook.armed.store(true, Ordering::SeqCst);
            delete(&stack, "retry", 30).await?;
            hook.failed.notified().await;
            assert!(removal_deadline(&store.load_namespace_by_id(id).await?.unwrap()).is_none());
            assert_eq!(store.list_runs_for_namespace(id).await?.len(), 1);
            tokio::time::advance(std::time::Duration::from_secs(2)).await;
            deletion_progress(&store, id).await?;
            assert!(store.list_runs_for_namespace(id).await?.is_empty());
            tokio::time::advance(std::time::Duration::from_secs(29)).await;
            assert!(store.load_namespace_by_id(id).await?.is_some());
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            removed(&store, id).await?;
            stack.tasks.cancel_and_join().await;
            Ok(())
        })
        .await
}

#[tokio::test(start_paused = true)]
async fn namespace_restart_recreates_default_without_aliasing_its_pending_deletion() -> Result<()> {
    let clock = Arc::new(TestClock::new());
    let store = InMemoryStore::default();
    let stack = node(&store, 31, None).await?;
    start(&stack, "default", "old-workflow").await?;
    let old = store.load_namespace("default").await?.unwrap().namespace_id;
    delete(&stack, "default", 30).await?;
    let marked = deletion_progress(&store, old).await?;
    stack.tasks.cancel_and_join().await;

    let restarted = background_node(&store, clock).await?;
    let replacement = store.load_namespace("default").await?.unwrap();
    assert_ne!(replacement.namespace_id, old);
    assert_eq!(replacement.namespace_id.0.get_version_num(), 4);
    assert_eq!(
        replacement.state,
        tokeira_storage::NamespaceState::Registered
    );
    assert_eq!(store.load_namespace_by_id(old).await?, Some(marked));
    let request = api::StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "new-workflow".into(),
        request_id: "start-new-workflow".into(),
        workflow_type: Some(common::WorkflowType {
            name: "test".into(),
        }),
        task_queue: Some(taskqueue::TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let response = restarted
        .0
        .service
        .call(tokeira_edge::InProcessGrpcRequest {
            service: "temporal.api.workflowservice.v1.WorkflowService".into(),
            rpc: "StartWorkflowExecution".into(),
            headers: Default::default(),
            proto: request.encode_to_vec().into(),
        })
        .await?;
    let run = api::StartWorkflowExecutionResponse::decode(response.proto.as_slice())?;
    let key = tokeira_types::RunKey::derive(
        replacement.namespace_id,
        &tokeira_types::WorkflowId("new-workflow".into()),
        tokeira_types::RunId(uuid::Uuid::parse_str(&run.run_id)?),
    );
    tokio::time::advance(std::time::Duration::from_secs(29)).await;
    assert!(store.load_namespace_by_id(old).await?.is_some());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    removed(&store, old).await?;
    assert!(store.list_runs_for_namespace(old).await?.is_empty());
    assert_eq!(store.load_namespace("default").await?, Some(replacement));
    assert!(matches!(
        store.load_run(key).await?,
        tokeira_kernel::LoadedRun::Existing(_)
    ));
    assert_eq!(
        store
            .list_runs_for_namespace(store.load_namespace("default").await?.unwrap().namespace_id)
            .await?,
        vec![key]
    );
    restarted.stop().await;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum TargetCommand {
    Child,
    Signal,
    Cancel,
}

impl TargetCommand {
    // Lookup still uses the deprecated namespace name before comparing IDs
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:982-993,1156-1172,1271-1282 @ v1.32.0).
    #[allow(deprecated)]
    fn wire(self, namespace: &str) -> command::Command {
        let (command_type, attributes) = match self {
            Self::Child => (
                tokeira_proto::enums::CommandType::StartChildWorkflowExecution,
                command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                    command::StartChildWorkflowExecutionCommandAttributes {
                        namespace: namespace.into(),
                        workflow_id: "target".into(),
                        workflow_type: Some(common::WorkflowType { name: "test".into() }),
                        task_queue: Some(taskqueue::TaskQueue {
                            name: "queue".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ),
            Self::Signal => (
                tokeira_proto::enums::CommandType::SignalExternalWorkflowExecution,
                command::command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    command::SignalExternalWorkflowExecutionCommandAttributes {
                        namespace: namespace.into(),
                        execution: Some(common::WorkflowExecution {
                            workflow_id: "target".into(),
                            ..Default::default()
                        }),
                        signal_name: "signal".into(),
                        ..Default::default()
                    },
                ),
            ),
            Self::Cancel => (
                tokeira_proto::enums::CommandType::RequestCancelExternalWorkflowExecution,
                command::command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                        namespace: namespace.into(),
                        workflow_id: "target".into(),
                        ..Default::default()
                    },
                ),
            ),
        };
        command::Command {
            command_type: command_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn failure_cause(self) -> WorkflowTaskFailedCause {
        match self {
            Self::Child => WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
            Self::Signal => WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
            Self::Cancel => {
                WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes
            }
        }
    }

    fn recorded_id(self, event: &HistoryEventKind) -> Option<NamespaceId> {
        match (self, event) {
            (
                Self::Child,
                HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { namespace_id, .. },
            )
            | (
                Self::Signal,
                HistoryEventKind::SignalExternalWorkflowExecutionInitiated { namespace_id, .. },
            )
            | (
                Self::Cancel,
                HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                    namespace_id,
                    ..
                },
            ) => Some(*namespace_id),
            _ => None,
        }
    }
}

async fn command_target_binding(command: TargetCommand) -> Result<()> {
    for target in ["unknown", "other", "source", ""] {
        let store = InMemoryStore::default();
        let stack = node(&store, 32, None).await?;
        let source = register(&stack, &store, "source").await?;
        let other = register(&stack, &store, "other").await?;
        start(&stack, "source", "parent").await?;
        let poll = || {
            stack.workflow.poll_workflow_task_queue(worker_poll(
                api::PollWorkflowTaskQueueRequest {
                    namespace: "source".into(),
                    task_queue: Some(taskqueue::TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    identity: "worker".into(),
                    ..Default::default()
                },
            ))
        };
        let task = poll().await?.into_inner();
        assert!(!task.task_token.is_empty());
        let key = store.list_runs_for_namespace(source).await?[0];
        let before = store.load_run(key).await?;
        let history = store.read_history(key, 0, 100).await?;
        let mut commands = Vec::new();
        if matches!(target, "unknown" | "other") {
            commands.push(command::Command {
                command_type: tokeira_proto::enums::CommandType::StartTimer as i32,
                attributes: Some(command::command::Attributes::StartTimerCommandAttributes(
                    command::StartTimerCommandAttributes {
                        timer_id: "must-not-be-stored".into(),
                        start_to_fire_timeout: Some(prost_types::Duration {
                            seconds: 60,
                            nanos: 0,
                        }),
                    },
                )),
                ..Default::default()
            });
        }
        commands.push(command.wire(target));
        let complete = |task_token| {
            stack.workflow.respond_workflow_task_completed(Request::new(
                api::RespondWorkflowTaskCompletedRequest {
                    namespace: "source".into(),
                    task_token,
                    identity: "worker".into(),
                    commands: commands.clone(),
                    ..Default::default()
                },
            ))
        };
        let result = complete(task.task_token).await;
        if target == "unknown" {
            assert_eq!(result.unwrap_err().code(), Code::NotFound);
            assert_eq!(store.load_run(key).await?, before);
            assert_eq!(store.read_history(key, 0, 100).await?, history);
            assert!(store.list_runs_for_namespace(other).await?.is_empty());
        } else if target == "other" {
            let cause = command.failure_cause();
            let message = format!(
                "{}: cross namespace commands are not allowed",
                cause.as_str()
            );
            let status = result.unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), message);
            // The first attempt records only the failure. The transient retry writes
            // nothing, even for commands before the refusal
            // (service/history/api/respondworkflowtaskcompleted/api.go:486-512
            // and service/history/workflow/workflow_task_state_machine.go:930-943 @ v1.32.0).
            let failed = store.read_history(key, 0, 100).await?;
            assert_eq!(failed.len(), history.len() + 1);
            assert!(failed.starts_with(&history));
            assert!(matches!(
                &failed.last().unwrap().kind,
                HistoryEventKind::WorkflowTaskFailed { failure_cause, .. } if *failure_cause == cause
            ));
            assert!(store.list_runs_for_namespace(other).await?.is_empty());

            let retry = poll().await?.into_inner();
            assert_eq!(retry.attempt, 2);
            let before_retry = store.load_run(key).await?;
            let status = complete(retry.task_token).await.unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), message);
            assert_eq!(store.load_run(key).await?, before_retry);
            assert_eq!(store.read_history(key, 0, 100).await?, failed);
            assert!(store.list_runs_for_namespace(other).await?.is_empty());
        } else {
            result?;
            let recorded: Vec<_> = store
                .read_history(key, 0, 100)
                .await?
                .iter()
                .filter_map(|event| command.recorded_id(&event.kind))
                .collect();
            assert_eq!(recorded, vec![source], "target {target:?}");
        }
        stack.tasks.cancel_and_join().await;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn namespace_completion_binds_child_target_or_rejects_without_writes() -> Result<()> {
    command_target_binding(TargetCommand::Child).await
}

#[tokio::test(start_paused = true)]
async fn namespace_completion_binds_signal_target_or_rejects_without_writes() -> Result<()> {
    command_target_binding(TargetCommand::Signal).await
}

#[tokio::test(start_paused = true)]
async fn namespace_completion_binds_cancel_target_or_rejects_without_writes() -> Result<()> {
    command_target_binding(TargetCommand::Cancel).await
}
