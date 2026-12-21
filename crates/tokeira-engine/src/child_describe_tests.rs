//! Exercise the resolver and public projection on committed history. The
//! oracle follows the child events, independent of the kernel's stored copy.

use super::{ExecutionResolver, StoreExecutionResolver, tests::boot_start_request};
use async_trait::async_trait;
use proptest::prelude::*;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokeira_edge::{
    InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace,
    grpc::translate::describe_response_to_proto,
};
use tokeira_kernel::{
    BasicKernel, ChildStartSeed, ChildWorkflowState, Command, ContinueAsNewVersioningBehavior,
    HistoryEvent, HistoryEventKind as Event, Kernel, LoadedRun, ParentClosePolicy, RetryState,
    StartRequest, StartWorkflowTaskRequest, TerminateRequest, Transition, WorkflowCommand,
    WorkflowExecutionTimedOutRequest, WorkflowState, WorkflowTaskCompletedRequest,
    WorkflowTimeoutType,
};
#[cfg(feature = "dsql-integration")]
use tokeira_storage::dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, ReservoirConfig};
use tokeira_storage::{
    CommitResult, HISTORY_READ_PAGE, InMemoryStore, RunRepository, WriteFence,
    test_hooks::{
        StoreAccess, StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokeira_types::{
    Payload, Payloads, RequestContext, RequestId, RunId, ShardEpoch, TaskQueueName, WorkerIdentity,
    WorkflowId, WorkflowTaskToken, WorkflowType,
};

#[derive(Debug, Default)]
struct Reads(AtomicUsize);

#[async_trait]
impl StoreHook for Reads {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        assert_eq!(call.access, StoreAccess::Read);
        if call.method == "read_history" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

async fn fixture() -> (
    InMemoryStore,
    Arc<InMemoryNamespaceCache>,
    StartRequest,
    Transition,
) {
    let cache = Arc::new(InMemoryNamespaceCache::new());
    let ns = ResolvedNamespace::active("parent");
    let start = boot_start_request(ns.namespace_id, 0);
    cache.insert(ns).await.unwrap();
    let initial = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start.clone()))
        .unwrap();
    (InMemoryStore::default(), cache, start, initial)
}

async fn commit(repo: &impl RunRepository, t: Transition) -> WorkflowState {
    let CommitResult::Applied { new_state } = repo
        .commit_transition(t.next_state.run_key, t, WriteFence::Unfenced)
        .await
        .unwrap()
    else {
        panic!("commit failed")
    };
    new_state
}

fn push(t: &mut Transition, kind: Event) -> i64 {
    t.next_state.last_event_id += 1;
    let event_id = t.next_state.last_event_id;
    t.history_events.push(HistoryEvent {
        event_id,
        kind,
        happened_at: t.next_state.started_at,
        event_group_markers: vec![],
        user_metadata: None,
    });
    t.event_principals.push(None);
    event_id
}

fn child(t: &mut Transition, policy: ParentClosePolicy, ty: &str, run: Option<RunId>) -> i64 {
    let namespace_id = t.next_state.namespace_id;
    let workflow_type = WorkflowType(ty.into());
    let child_workflow_id = WorkflowId("invoice".into());
    let id = push(
        t,
        Event::StartChildWorkflowExecutionInitiated {
            workflow_task_completed_event_id: 1,
            child_workflow_id: child_workflow_id.clone(),
            workflow_type: workflow_type.clone(),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            namespace_id,
            namespace: None,
            header: None,
            memo: Default::default(),
            search_attributes: Default::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: policy,
            priority: None,
        },
    );
    let started = run.map(|child_run_id| {
        push(
            t,
            Event::ChildWorkflowExecutionStarted {
                child_run_id,
                child_workflow_id: child_workflow_id.clone(),
                workflow_type: workflow_type.clone(),
                initiated_event_id: id,
                namespace_id: Some(namespace_id),
                namespace: None,
                header: None,
            },
        )
    });
    t.next_state.children.insert(
        id,
        ChildWorkflowState {
            child_workflow_id,
            namespace_id,
            namespace: None,
            workflow_type,
            header: None,
            child_run_id: run,
            initiated_event_id: id,
            started_event_id: started,
            parent_close_policy: policy,
        },
    );
    id
}

type Rows = BTreeMap<i64, (String, String, String, i32)>;

fn expected(events: &[HistoryEvent]) -> Rows {
    let mut rows = Rows::new();
    for e in events {
        match &e.kind {
            Event::StartChildWorkflowExecutionInitiated {
                child_workflow_id,
                workflow_type,
                parent_close_policy,
                ..
            }
            | Event::StartChildWorkflowExecutionInitiatedV2 {
                child_workflow_id,
                workflow_type,
                parent_close_policy,
                ..
            } => {
                let policy = match parent_close_policy {
                    ParentClosePolicy::Terminate => 1,
                    ParentClosePolicy::Abandon => 2,
                    ParentClosePolicy::RequestCancel => 3,
                };
                rows.insert(
                    e.event_id,
                    (
                        child_workflow_id.0.clone(),
                        String::new(),
                        workflow_type.0.clone(),
                        policy,
                    ),
                );
            }
            Event::ChildWorkflowExecutionStarted {
                initiated_event_id,
                child_run_id,
                ..
            } => rows.get_mut(initiated_event_id).unwrap().1 = child_run_id.0.to_string(),
            Event::ChildWorkflowExecutionTerminated {
                initiated_event_id, ..
            }
            | Event::StartChildWorkflowExecutionFailed {
                initiated_event_id, ..
            } => {
                rows.remove(initiated_event_id);
            }
            _ => {}
        }
    }
    rows
}

async fn describe(
    repo: &InMemoryStore,
    cache: Arc<InMemoryNamespaceCache>,
    start: &StartRequest,
) -> anyhow::Result<(Rows, usize)> {
    let before = repo.snapshot().await?;
    let result = describe_with_reads(repo.clone(), cache, start).await;
    assert_eq!(before, repo.snapshot().await?);
    result
}

async fn describe_with_reads(
    repo: impl RunRepository + 'static,
    cache: Arc<InMemoryNamespaceCache>,
    start: &StartRequest,
) -> anyhow::Result<(Rows, usize)> {
    let reads = Arc::new(Reads::default());
    let resolver =
        StoreExecutionResolver::new(Arc::new(HookedRepository::new(repo, reads.clone())), cache);
    let result = in_task(
        TaskKey::root("Describe"),
        resolver.describe_execution("parent", &start.workflow_id.0, Some(start.run_id)),
    )
    .await;
    let response = describe_response_to_proto(result?.unwrap());
    let mut rows = Rows::new();
    for row in response.pending_children {
        assert!(
            rows.insert(
                row.initiated_id,
                (
                    row.workflow_id,
                    row.run_id,
                    row.workflow_type_name,
                    row.parent_close_policy
                )
            )
            .is_none()
        );
    }
    Ok((rows, reads.0.load(Ordering::Relaxed)))
}

fn terminate(state: WorkflowState) -> Transition {
    let now = state.started_at;
    BasicKernel
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: String::new(),
                details: None,
                identity: String::new(),
                links: vec![],
                request: RequestContext::unattributed(now),
                now,
            }),
        )
        .unwrap()
}

#[tokio::test]
async fn legacy_describe_crosses_pages_and_stops_at_close() {
    for pages in [1, 2, 3] {
        let (repo, cache, start, mut t) = fixture().await;
        let failed = child(&mut t, ParentClosePolicy::Terminate, "failed", None);
        while t.history_events.len() < pages * HISTORY_READ_PAGE - 1 {
            push(
                &mut t,
                Event::TimerFired {
                    timer_id: "timer".into(),
                    started_event_id: 1,
                },
            );
        }
        child(
            &mut t,
            ParentClosePolicy::Abandon,
            "bill",
            Some(RunId::new()),
        );
        push(
            &mut t,
            Event::StartChildWorkflowExecutionFailed {
                child_workflow_id: WorkflowId("invoice".into()),
                initiated_event_id: failed,
                namespace_id: start.namespace_id,
                namespace: None,
                workflow_type: WorkflowType("failed".into()),
                cause: "WORKFLOW_ALREADY_EXISTS".into(),
            },
        );
        t.next_state.children.remove(&failed);
        let rows = expected(&t.history_events);
        let mut close = terminate(commit(&repo, t).await);
        close.next_state.closed_children_for_describe = None;
        child(
            &mut close,
            ParentClosePolicy::Terminate,
            "after-close",
            None,
        );
        close.next_state.children.clear();
        commit(&repo, close).await;
        assert_eq!(
            describe(&repo, cache, &start).await.unwrap(),
            (rows, pages + 1)
        );
    }
}

#[tokio::test]
async fn legacy_describe_refuses_incomplete_history() {
    for gap in [false, true] {
        let (repo, cache, start, mut t) = fixture().await;
        child(
            &mut t,
            ParentClosePolicy::Abandon,
            "bill",
            Some(RunId::new()),
        );
        if gap {
            t.history_events.remove(2);
            t.event_principals.remove(2);
        }
        let mut close = terminate(commit(&repo, t).await);
        close.next_state.closed_children_for_describe = None;
        if !gap {
            close.history_events.clear();
            close.event_principals.clear();
        }
        commit(&repo, close).await;
        assert!(describe(&repo, cache, &start).await.is_err());
    }
}

async fn close_parent(repo: &InMemoryStore, state: WorkflowState, path: usize) -> Transition {
    let now = state.started_at;
    if path == 0 {
        return terminate(state);
    }
    if path == 1 {
        return BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                    timeout_type: WorkflowTimeoutType::RunTimeout,
                    retry_state: RetryState::Timeout,
                    new_execution_run_id: None,
                    now,
                }),
            )
            .unwrap();
    }
    let task = state.pending_workflow_task.as_ref().unwrap();
    let start = StartWorkflowTaskRequest {
        worker_version: None,
        logical_seq: task.logical_seq,
        worker_identity: WorkerIdentity("worker".into()),
        request_id: "start-task".into(),
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        deployment_transition: None,
        deployment_transition_revision_number: None,
        polled_task_queue: state.task_queue.clone(),
        now,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
    };
    let state = commit(
        repo,
        BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskStarted(start),
            )
            .unwrap(),
    )
    .await;
    let task = state.pending_workflow_task.as_ref().unwrap();
    let command = match path {
        2 => WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        },
        3 => WorkflowCommand::FailWorkflow {
            failure: Payload::new(vec![]),
        },
        4 => WorkflowCommand::CancelWorkflow { details: None },
        _ => WorkflowCommand::ContinueAsNew {
            inherit_build_id: false,
            header: None,
            new_run_id: RunId::new(),
            workflow_type: WorkflowType("next".into()),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            memo: Default::default(),
            search_attributes: Default::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
            successor_versioning_info: None,
        },
    };
    let commands = vec![
        WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            versioning_override: None,
            child_workflow_id: WorkflowId("invoice".into()),
            namespace_id: state.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("closing".into()),
            task_queue: state.task_queue.clone(),
            input: Payloads::default(),
            header: None,
            memo: Default::default(),
            search_attributes: Default::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: state.workflow_task_timeout,
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Abandon,
            reuse_policy: Default::default(),
            priority: None,
        },
        command,
    ];
    let request = WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: task.logical_seq,
            started_event_id: task.started_event_id.unwrap(),
            attempt: task.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands,
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: tokeira_types::RequestContext::unattributed(now),
        now,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    };
    BasicKernel
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap()
}

async fn check_description(path: usize, offset: usize, types: Vec<String>, legacy: bool) {
    let (repo, cache, start, mut t) = fixture().await;
    let first = RunId::new();
    for (i, ty) in types.iter().enumerate() {
        let policy = [
            ParentClosePolicy::Terminate,
            ParentClosePolicy::RequestCancel,
            ParentClosePolicy::Abandon,
        ][(i + offset) % 3];
        let id = child(&mut t, policy, ty, (i % 2 == 0).then_some(first));
        if i == 1 {
            t.next_state.outbound.as_mut().unwrap().child_seeds.insert(
                id,
                ChildStartSeed {
                    child_run_id: RunId::new(),
                    request_id: RequestId("seed".into()),
                    prepared_at: start.now,
                    parent_namespace_name: None,
                    root_workflow_id: None,
                    root_run_id: None,
                    effective_priority: None,
                    versioning_info: None,
                },
            );
        }
    }
    let finished = child(
        &mut t,
        ParentClosePolicy::Abandon,
        "finished",
        Some(RunId::new()),
    );
    push(
        &mut t,
        Event::ChildWorkflowExecutionTerminated {
            child_workflow_id: WorkflowId("invoice".into()),
            namespace_id: start.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("finished".into()),
            initiated_event_id: finished,
            started_event_id: finished + 1,
        },
    );
    t.next_state.children.remove(&finished);
    let mut events = t.history_events.clone();
    let live = commit(&repo, t).await;
    assert_eq!(
        describe(&repo, cache.clone(), &start).await.unwrap(),
        (expected(&events), 0)
    );
    let mut close = close_parent(&repo, live, path).await;
    events.extend(close.history_events.iter().cloned());
    if legacy {
        close.next_state.closed_children_for_describe = None;
    }
    commit(&repo, close).await;
    let restored = InMemoryStore::from_snapshot(&repo.snapshot().await.unwrap()).unwrap();
    assert_eq!(
        describe(&restored, cache, &start).await.unwrap(),
        (expected(&events), usize::from(legacy))
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 5
    // Each close preserves exactly the fields pending in the parent's event stream.
    #[test]
    fn describe_children_match_events_through_close(
        offset in 0usize..3, types in prop::collection::vec("[a-z]{1,8}",4..8), legacy in any::<bool>()
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            for path in 0..6 {
                Box::pin(check_description(path,offset,types.clone(),legacy)).await;
            }
        });
    }
}

// Describe must follow a child start across pages within the closing batch when no copy exists.
#[cfg(feature = "dsql-integration")]
#[tokio::test]
async fn child_describe_live_folds_across_closing_batch_pages() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let store = DsqlStore::from_database_url_for_tests(
        url,
        DsqlPoolConfig {
            migration: MigrationConfig {
                migrations_dir: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            reservoir: ReservoirConfig::default(),
            shard_count: 8,
            ..Default::default()
        },
    )
    .await?;
    let (director, repo, _, _, _) = store.into_parts();
    let (_, cache, start, mut t) = fixture().await;
    let failed = child(&mut t, ParentClosePolicy::Abandon, "failed", None);
    while t.history_events.len() < HISTORY_READ_PAGE - 1 {
        push(
            &mut t,
            Event::TimerFired {
                timer_id: "timer".into(),
                started_event_id: 1,
            },
        );
    }
    let mut close = terminate(commit(&repo, t).await);
    assert_eq!(close.history_events.len(), 1);
    let end = close.history_events.pop().unwrap();
    assert!(matches!(
        end.kind,
        Event::WorkflowExecutionTerminated { .. }
    ));
    close.event_principals.pop();
    close.next_state.last_event_id -= 1;
    // Leave only the initiation on the first page. Stopping there would keep
    // the failed child and lose the second child's run ID.
    let run = RunId::new();
    let id = child(&mut close, ParentClosePolicy::Abandon, "bill", Some(run));
    assert_eq!(id, HISTORY_READ_PAGE as i64);
    push(
        &mut close,
        Event::StartChildWorkflowExecutionFailed {
            child_workflow_id: WorkflowId("invoice".into()),
            initiated_event_id: failed,
            namespace_id: start.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("failed".into()),
            cause: "WORKFLOW_ALREADY_EXISTS".into(),
        },
    );
    push(&mut close, end.kind);
    close.next_state.children.clear();
    close.next_state.closed_children_for_describe = None;
    commit(&repo, close).await;
    let LoadedRun::Existing(state) = repo.load_run(start.run_key).await? else {
        panic!("closed parent missing");
    };
    assert!(!state.is_open() && state.closed_children_for_describe.is_none());
    let rows = Rows::from([(id, ("invoice".into(), run.0.to_string(), "bill".into(), 2))]);
    assert_eq!(describe_with_reads(repo, cache, &start).await?, (rows, 2));
    director.shutdown().await
}
