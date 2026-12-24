//! `admitted-updates-after-restart` through the runtime on the in-memory store.
//!
//! A restart is a new runtime over the same store: it holds none of the update
//! requests the old one held, as a node holds none after it restarts or takes
//! a run over. A run then keeps only the admitted updates it can deliver, so a
//! client's retry of a lost update is admitted anew and gets its outcome, no
//! empty speculative task follows a lost update, and the continue-as-new advice
//! leaves lost updates out. The updates a reset reapplied stay in flight.
// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokeira_storage::WriteFence;

use anyhow::Result;
use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    LoadedRun, Reject, ResetRequest, StartRequest, Transition, UpdateProtocolBody, WorkflowCommand,
    WorkflowState, WorkflowTaskCompletedRequest,
    limits::{UpdateLimit, UpdateLimitExceeded},
};
use tokeira_runtime::{
    ActivityTimeoutScannerConfig, KernelRejected, LaneConfig, NexusCompletionDeps,
    NexusEndpointRegistry, NexusTimeoutScannerConfig, NoopNexusHttpClient, QueryResult,
    StartedWorkflowTask, TimerScannerConfig, TokeiraRuntime, UpdateLifecycleStage, UpdateOutcome,
    UpdateWaitPolicy, WorkflowActivation, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
use tokeira_types::{
    ExecutionRef, Memo, NamespaceId, Payload, Payloads, QueueKey, RequestContext, RequestId, RunId,
    RunKey, SearchAttributes, ShardId, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId,
    WorkflowType,
};

const QUEUE: &str = "restart-queue";
const WORKFLOW: &str = "restarted";

fn runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    )
}

async fn stop(runtime: TokeiraRuntime<InMemoryStore>) {
    let shutdown = runtime.shutdown_handle();
    // Drop requests cancellation; joining makes this a stopped-node restart.
    // Otherwise an old discovery read can still hold the shared store lock
    // while the replacement's synchronous readiness check inspects it.
    drop(runtime);
    shutdown
        .wait(Instant::now() + std::time::Duration::from_secs(10))
        .await
        .expect("prior runtime tasks finish before replacement construction");
}

/// The node after a restart: a new runtime over the same store that takes its
/// shard and recovers it, republishing the runs' pending workflow tasks.
async fn restarted(store: Arc<InMemoryStore>) -> Result<TokeiraRuntime<InMemoryStore>> {
    let runtime = TokeiraRuntime::new_with_nexus_and_shards(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        1,
        "restarted-owner".to_string(),
        false,
    );
    runtime.acquire_shard(ShardId(0)).await?;
    Ok(runtime)
}

fn context(request_id: &str) -> RequestContext {
    RequestContext {
        request_id: RequestId(request_id.to_string()),
        caller_identity: Some("tester".to_string()),
        principal: None,
        received_at: OffsetDateTime::now_utc(),
    }
}

fn start_request(namespace_id: NamespaceId) -> StartRequest {
    let run_id = RunId::new();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(namespace_id, &WorkflowId(WORKFLOW.to_string()), run_id),
        namespace_id,
        workflow_id: WorkflowId(WORKFLOW.to_string()),
        run_id,
        workflow_type: WorkflowType("restarted".to_string()),
        task_queue: TaskQueueName(QUEUE.to_string()),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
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
        request: context("start"),
        now: OffsetDateTime::now_utc(),
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

fn execution(namespace_id: NamespaceId) -> ExecutionRef {
    ExecutionRef {
        namespace_id,
        workflow_id: WorkflowId(WORKFLOW.to_string()),
        run_id: None,
    }
}

async fn start(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<RunKey> {
    match runtime.start_workflow(start_request(namespace_id)).await? {
        CommitResult::Applied { new_state } => Ok(new_state.run_key),
        other => anyhow::bail!("start not applied: {other:?}"),
    }
}

/// One poll through the public poll path, answered `None` when no task arrives
/// within `wait_ms`. That path discards a task whose start the run refuses as
/// stale, as a worker's PollWorkflowTaskQueue does.
async fn poll(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    wait_ms: u64,
) -> Result<Option<StartedWorkflowTask>> {
    match poll_any(runtime, namespace_id, wait_ms).await? {
        Some(WorkflowActivation::WorkflowTask(task)) => Ok(Some(task)),
        Some(WorkflowActivation::QueryTask(_)) => anyhow::bail!("no query was sent"),
        None => Ok(None),
    }
}

/// One poll as [`poll`], for a workflow task or a query.
async fn poll_any(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    wait_ms: u64,
) -> Result<Option<WorkflowActivation>> {
    runtime
        .poll_workflow_activation(
            QueueKey {
                namespace_id,
                task_queue: TaskQueueName(QUEUE.to_string()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            None,
            WorkerIdentity("worker".to_string()),
            tokio::time::Duration::from_millis(wait_ms),
        )
        .await
}

fn completion(
    task: StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: task.token,
        identity: WorkerIdentity("worker".to_string()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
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
        request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        now: OffsetDateTime::now_utc(),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

fn accept(update_id: &str) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/accept"),
        body: UpdateProtocolBody::Accepted {
            accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                update_id.to_string(),
                "handler".to_string(),
                Payloads::default(),
            )),
            update_id: update_id.to_string(),
            sequencing_event_id: 1,
        },
    }
}

fn result_of(update_id: &str) -> Payloads {
    Payloads(vec![Payload::new(update_id.as_bytes())])
}

fn complete(update_id: &str) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/complete"),
        body: UpdateProtocolBody::Completed {
            update_id: update_id.to_string(),
            result: result_of(update_id),
            failure: None,
            identity: String::new(),
            meta_update_id: Some(update_id.to_string()),
        },
    }
}

/// Admit `update_id` and return once it is admitted.
async fn admit(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    update_id: &str,
) -> Result<()> {
    runtime
        .update_workflow(
            execution(namespace_id),
            tokeira_kernel::AdmittedUpdateRequest::new(
                update_id.to_string(),
                "handler".to_string(),
                Payloads::default(),
            ),
            context(update_id),
            Duration::milliseconds(200),
            UpdateWaitPolicy::Admitted,
            100,
            false,
        )
        .await?;
    Ok(())
}

/// Rewrite the run's stored state with `seed`, outside the lane, as a run that
/// reached it by ordinary traffic would hold it.
async fn seed(
    store: &InMemoryStore,
    run_key: RunKey,
    seed: impl FnOnce(&mut WorkflowState),
) -> Result<()> {
    let LoadedRun::Existing(state) = store.load_run(run_key).await? else {
        anyhow::bail!("run stored");
    };
    let mut seeded = state.clone();
    seeded.transition_seq = state.transition_seq.next();
    seed(&mut seeded);
    store
        .commit_transition(
            run_key,
            Transition {
                expected_seq: state.transition_seq,
                next_state: seeded,
                history_events: Default::default(),
                event_principals: Default::default(),
                request_dedupe_ops: Default::default(),
                activity_ops: Default::default(),
                timer_ops: Default::default(),
                dispatch_ops: Default::default(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: None,
                current_run_seen: None,
            },
            WriteFence::Unfenced,
        )
        .await?;
    Ok(())
}

async fn stored(store: &InMemoryStore, run_key: RunKey) -> Result<WorkflowState> {
    match store.load_run(run_key).await? {
        LoadedRun::Existing(state) => Ok(state),
        LoadedRun::Absent => anyhow::bail!("run stored"),
    }
}

fn update_refusal(error: &anyhow::Error) -> Option<UpdateLimit> {
    match error.downcast_ref::<KernelRejected>()? {
        KernelRejected(Reject::UpdateLimitExceeded(UpdateLimitExceeded { limit, .. })) => {
            Some(*limit)
        }
        _ => None,
    }
}

/// A worker that answers each workflow task by accepting and completing every
/// update it carries, until `done` is set. Returns how many tasks it was given.
async fn work_updates(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    done: &AtomicBool,
) -> Result<usize> {
    let mut tasks = 0;
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    while !done.load(Ordering::SeqCst) && Instant::now() < deadline {
        let Some(task) = poll(runtime, namespace_id, 100).await? else {
            continue;
        };
        tasks += 1;
        let updates = runtime.pending_update_transports(task.run_key, false);
        let commands = updates
            .iter()
            .flat_map(|update| [accept(&update.update_id), complete(&update.update_id)])
            .collect::<Vec<_>>();
        runtime
            .complete_workflow_task(completion(task, commands))
            .await?;
    }
    Ok(tasks)
}

/// Retry `update_id` until it completes, while a worker answers the run's
/// tasks; the retry's answer.
async fn retry_while_working(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    update_id: &str,
) -> Result<tokeira_runtime::UpdateLifecycleSnapshot> {
    let done = AtomicBool::new(false);
    let retry = async {
        let answer = runtime
            .update_workflow(
                execution(namespace_id),
                tokeira_kernel::AdmittedUpdateRequest::new(
                    update_id.to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                context(&format!("{update_id}-retry")),
                Duration::seconds(3),
                UpdateWaitPolicy::Completed,
                100,
                false,
            )
            .await;
        done.store(true, Ordering::SeqCst);
        answer
    };
    let (answer, worked) = tokio::join!(retry, work_updates(runtime, namespace_id, &done));
    worked?;
    answer
}

fn completed_with_its_result(answer: &tokeira_runtime::UpdateLifecycleSnapshot) -> bool {
    answer.stage == UpdateLifecycleStage::Completed
        && matches!(
            &answer.outcome,
            Some(UpdateOutcome::Completed { result, .. }) if *result == result_of(&answer.update_id)
        )
}

/// A client's retry of an update whose request a restart lost is admitted
/// anew, delivered, and answered with its outcome (bugfix 1.1, 2.2).
#[tokio::test]
async fn a_lost_updates_retry_gets_its_outcome() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = runtime(store.clone());
    start(&before, namespace_id).await?;
    admit(&before, namespace_id, "lost").await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    let answer = retry_while_working(&after, namespace_id, "lost").await?;
    assert!(completed_with_its_result(&answer), "{answer:?}");
    Ok(())
}

/// After a restart, the speculative task scheduled for a lost update is not
/// worked over and over: a worker polling for it gets none, or none after the
/// first (bugfix 1.2, 2.3). The forget drops the stored task when the poll
/// tries to start it, and the poll discards the refused start.
#[tokio::test]
async fn no_empty_speculative_task_follows_a_lost_update() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = runtime(store.clone());
    start(&before, namespace_id).await?;
    let first = poll(&before, namespace_id, 200)
        .await?
        .expect("the first workflow task");
    before
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    admit(&before, namespace_id, "lost").await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    if let Some(stray) = poll(&after, namespace_id, 300).await? {
        assert!(
            after
                .pending_update_transports(stray.run_key, false)
                .is_empty(),
            "the restart lost the update's request"
        );
        after
            .complete_workflow_task(completion(stray, Vec::new()))
            .await?;
    }
    let next = poll(&after, namespace_id, 300).await?;
    assert!(
        next.is_none(),
        "a workflow task followed the empty one: {:?}",
        next.map(|task| task.token)
    );
    Ok(())
}

/// The continue-as-new advice counts in flight only the updates a run can
/// deliver, so lost updates don't bring it forward (bugfix 1.3, 2.5).
#[tokio::test]
async fn the_advice_leaves_out_lost_updates() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = runtime(store.clone());
    let run_key = start(&before, namespace_id).await?;
    // 1,795 completed and ten in flight would reach v1.31.0's 1,800 (90% of
    // the 2,000 total).
    seed(&store, run_key, |state| {
        state.completed_update_count = 1_795
    })
    .await?;
    for index in 0..10 {
        admit(&before, namespace_id, &format!("lost-{index}")).await?;
    }
    stop(before).await;

    let after = restarted(store.clone()).await?;
    let task = poll(&after, namespace_id, 300)
        .await?
        .expect("the first workflow task survives the restart");
    assert!(
        !task.advice.suggest_continue_as_new,
        "the advice counted lost updates: {:?}",
        task.advice
    );
    Ok(())
}

/// The updates a reset reapplied count in flight, though the runtime holds no
/// request for them: with ten reapplied, an eleventh is refused (bugfix 1.4,
/// 2.5, 2.6).
#[tokio::test]
async fn a_resets_reapplied_updates_count_in_flight() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let runtime = runtime(store.clone());
    let run_key = start(&runtime, namespace_id).await?;
    let first = poll(&runtime, namespace_id, 200)
        .await?
        .expect("the first workflow task");
    runtime
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    let ids = (0..10)
        .map(|index| format!("reapplied-{index}"))
        .collect::<Vec<_>>();
    for id in &ids {
        admit(&runtime, namespace_id, id).await?;
    }
    let task = poll(&runtime, namespace_id, 200)
        .await?
        .expect("the task that carries the updates");
    let delivered = runtime.pending_update_transports(task.run_key, false);
    assert_eq!(delivered.len(), ids.len());
    runtime
        .complete_workflow_task(completion(task, ids.iter().map(|id| accept(id)).collect()))
        .await?;

    let base = stored(&store, run_key).await?;
    let new_run_id = RunId::new();
    Box::pin(runtime.reset_workflow(
        ExecutionRef {
            namespace_id,
            workflow_id: WorkflowId(WORKFLOW.to_string()),
            run_id: Some(base.run_id),
        },
        ResetRequest {
            // The first task's WorkflowTaskCompleted, before every acceptance.
            fork_event_id: 4,
            new_run_id,
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_versioning_overrides: Vec::new(),
            expected_current_run_key: None,
            reason: "reapply the accepted updates".to_string(),
            request: context("reset"),
            now: OffsetDateTime::now_utc(),
        },
    ))
    .await?;
    let successor = stored(
        &store,
        RunKey::derive(namespace_id, &WorkflowId(WORKFLOW.to_string()), new_run_id),
    )
    .await?;
    assert_eq!(successor.admitted_updates.len(), ids.len());

    let refused = admit(&runtime, namespace_id, "eleventh")
        .await
        .expect_err("ten reapplied updates fill the in-flight limit");
    assert_eq!(update_refusal(&refused), Some(UpdateLimit::InFlight));
    Ok(())
}

/// A lost update's retry is admitted under the update limits: once the updates
/// admitted after the restart fill the in-flight limit, it is refused (bugfix
/// 2.2, 2.5).
#[tokio::test]
async fn a_lost_updates_retry_meets_the_update_limits() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = runtime(store.clone());
    start(&before, namespace_id).await?;
    admit(&before, namespace_id, "lost").await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    // The first admission forgets the lost update, so ten new ones fit.
    for index in 0..10 {
        admit(&after, namespace_id, &format!("held-{index}")).await?;
    }
    let refused = admit(&after, namespace_id, "lost")
        .await
        .expect_err("the held updates fill the in-flight limit");
    assert_eq!(update_refusal(&refused), Some(UpdateLimit::InFlight));
    Ok(())
}

/// The updates a reset reapplied survive a restart: they still count in
/// flight, and a client's update with one of their ids joins it rather than
/// admitting another (bugfix 2.6, 3.3).
#[tokio::test]
async fn a_resets_reapplied_updates_survive_a_restart() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = runtime(store.clone());
    let run_key = start(&before, namespace_id).await?;
    let first = poll(&before, namespace_id, 200)
        .await?
        .expect("the first workflow task");
    before
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    let ids = (0..10)
        .map(|index| format!("reapplied-{index}"))
        .collect::<Vec<_>>();
    for id in &ids {
        admit(&before, namespace_id, id).await?;
    }
    let task = poll(&before, namespace_id, 200)
        .await?
        .expect("the task that carries the updates");
    assert_eq!(
        before.pending_update_transports(task.run_key, false).len(),
        ids.len()
    );
    before
        .complete_workflow_task(completion(task, ids.iter().map(|id| accept(id)).collect()))
        .await?;
    let base = stored(&store, run_key).await?;
    let new_run_id = RunId::new();
    before
        .reset_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: WorkflowId(WORKFLOW.to_string()),
                run_id: Some(base.run_id),
            },
            ResetRequest {
                fork_event_id: 4,
                new_run_id,
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "reapply the accepted updates".to_string(),
                request: context("reset"),
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    let joined = after
        .update_workflow(
            execution(namespace_id),
            tokeira_kernel::AdmittedUpdateRequest::new(
                ids[0].clone(),
                "handler".to_string(),
                Payloads::default(),
            ),
            context("rejoin"),
            Duration::milliseconds(200),
            UpdateWaitPolicy::Admitted,
            100,
            false,
        )
        .await?;
    assert_eq!(joined.stage, UpdateLifecycleStage::Admitted);
    let refused = admit(&after, namespace_id, "eleventh")
        .await
        .expect_err("the reapplied updates still fill the in-flight limit");
    assert_eq!(update_refusal(&refused), Some(UpdateLimit::InFlight));
    let successor = stored(
        &store,
        RunKey::derive(namespace_id, &WorkflowId(WORKFLOW.to_string()), new_run_id),
    )
    .await?;
    assert_eq!(successor.history_admitted_updates.len(), ids.len());
    Ok(())
}

/// A rejection that doesn't repeat the update's request.
fn reject(update_id: &str) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/reject"),
        body: UpdateProtocolBody::Rejected {
            update_id: update_id.to_string(),
            failure: Payload::new(b"rejected".to_vec()),
            has_request: false,
        },
    }
}

/// A run, and the speculative task that carries the update "lost" to a worker.
async fn sent_update(
    owner: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<(RunKey, StartedWorkflowTask)> {
    let run_key = start(owner, namespace_id).await?;
    let first = poll(owner, namespace_id, 200)
        .await?
        .expect("the first workflow task");
    owner
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    admit(owner, namespace_id, "lost").await?;
    let task = poll(owner, namespace_id, 200)
        .await?
        .expect("the task that carries the update");
    Ok((run_key, task))
}

fn is_missing_task(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(Reject::NoPendingWorkflowTask))
    )
}

/// A worker answers a speculative task that the node before the restart gave it. If
/// the run can't take the answer, the task isn't found, and nothing is recorded
/// (`respondworkflowtaskcompleted/api.go:201-212 @ v1.32.0`). An update that the new
/// node admitted meanwhile gets a task of its own.
#[tokio::test]
async fn a_refused_answer_to_a_task_from_before_the_restart_finds_no_task() -> Result<()> {
    let unknown_timer = WorkflowCommand::CancelTimer {
        timer_id: "unknown".to_string(),
    };
    for commands in [
        vec![reject("lost")],
        vec![complete("lost")],
        vec![accept("lost"), reject("unknown")],
        vec![unknown_timer],
    ] {
        for admitted_since in [false, true] {
            let case = format!("{commands:?} admitted_since={admitted_since}");
            let store = Arc::new(InMemoryStore::default());
            let namespace_id = NamespaceId::new();
            let before = restarted(store.clone()).await?;
            let (run_key, task) = sent_update(&before, namespace_id).await?;
            stop(before).await;

            let after = restarted(store.clone()).await?;
            if admitted_since {
                admit(&after, namespace_id, "new").await?;
            }
            let history = store.read_history(run_key, 0, 100).await?;
            for answer in ["the first", "its repeat"] {
                let error = after
                    .complete_workflow_task(completion(task.clone(), commands.clone()))
                    .await
                    .expect_err(&case);
                assert!(is_missing_task(&error), "{case}, {answer}: {error:#}");
                assert_eq!(
                    store.read_history(run_key, 0, 100).await?,
                    history,
                    "{case}"
                );
                let run = stored(&store, run_key).await?;
                assert_eq!(
                    run.pending_workflow_task.is_some(),
                    admitted_since,
                    "{case}"
                );
                if admitted_since {
                    // The next task is another one, so the repeat finds nothing either.
                    break;
                }
            }
            let next = poll(&after, namespace_id, 200).await?;
            assert_eq!(next.is_some(), admitted_since, "{case}");
            if next.is_some() {
                let updates = after.pending_update_transports(run_key, false);
                assert_eq!(updates.len(), 1, "{case}");
                assert_eq!(updates[0].update_id, "new", "{case}");
            }
        }
    }
    Ok(())
}

/// The run still takes an answer that brings the update back from its request.
#[tokio::test]
async fn an_acceptance_from_before_the_restart_is_taken() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = restarted(store.clone()).await?;
    let (run_key, task) = sent_update(&before, namespace_id).await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    after
        .complete_workflow_task(completion(task, vec![accept("lost"), complete("lost")]))
        .await?;
    let run = stored(&store, run_key).await?;
    assert!(run.completed_updates.contains("lost"));
    Ok(())
}

/// What happened to a run between the worker's poll and its answer.
#[derive(Clone, Copy, Debug)]
enum Since {
    /// Nothing: the node that gave the task out takes the answer.
    Nothing,
    /// A signal waits for the task's end, and the node restarted.
    SignalAndRestart,
    /// An activity started on a worker of another version, which the run now moves to,
    /// and the node restarted.
    MoveAndRestart,
}

/// A refused answer fails the task, and the history says so, if the node gave the task
/// out itself, or if the run shows a write that makes the task a normal one, which
/// v1.32.0 stores (`mutable_state_impl.go:7785-7844 @ v1.32.0`).
#[tokio::test]
async fn a_refused_answer_to_a_known_task_fails_it() -> Result<()> {
    for since in [
        Since::Nothing,
        Since::SignalAndRestart,
        Since::MoveAndRestart,
    ] {
        let store = Arc::new(InMemoryStore::default());
        let namespace_id = NamespaceId::new();
        let mut owner = restarted(store.clone()).await?;
        let (run_key, task) = sent_update(&owner, namespace_id).await?;
        if matches!(since, Since::SignalAndRestart) {
            let signal = tokeira_kernel::SignalRequest {
                signal_name: "wait".to_string(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: context("signal"),
                now: OffsetDateTime::now_utc(),
            };
            owner
                .signal_workflow(execution(namespace_id), signal)
                .await?;
        }
        if !matches!(since, Since::Nothing) {
            stop(owner).await;
            if matches!(since, Since::MoveAndRestart) {
                seed(&store, run_key, |state| {
                    let version = tokeira_kernel::WorkerDeploymentVersionRef {
                        deployment_name: "orders".to_string(),
                        build_id: "blue".to_string(),
                    };
                    state
                        .start_version_transition(
                            tokeira_kernel::VersionTarget::Deployment(version),
                            1,
                        )
                        .unwrap();
                })
                .await?;
            }
            owner = restarted(store.clone()).await?;
        }
        let error = owner
            .complete_workflow_task(completion(task, vec![reject("unknown")]))
            .await
            .expect_err("the run doesn't know the update");
        assert!(!is_missing_task(&error), "{since:?}: {error:#}");
        let failed = store
            .read_history(run_key, 0, 100)
            .await?
            .into_iter()
            .filter(|event| {
                matches!(
                    event.kind,
                    tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { .. }
                )
            })
            .count();
        assert_eq!(failed, 1, "{since:?}");
    }
    Ok(())
}

/// Ask the run a query, as a client does, and wait up to `wait_ms` for its answer.
async fn ask(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    wait_ms: i64,
) -> Result<QueryResult> {
    runtime
        .query_workflow(
            execution(namespace_id),
            "state".to_string(),
            Payloads::default(),
            Duration::milliseconds(wait_ms),
        )
        .await
}

fn query_answer() -> QueryResult {
    QueryResult::Completed {
        result: result_of("state"),
    }
}

/// Return once a query about the run waits for a workflow task.
async fn until_a_query_waits(
    runtime: &TokeiraRuntime<InMemoryStore>,
    run_key: RunKey,
) -> Result<()> {
    let waits = async {
        while !runtime.buffered_queries().has_buffered(run_key) {
            tokio::task::yield_now().await;
        }
    };
    Ok(tokio::time::timeout(std::time::Duration::from_secs(5), waits).await?)
}

/// A worker of the run's queue takes the next query and answers it.
async fn answer_query(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<()> {
    match poll_any(runtime, namespace_id, 1_000).await? {
        Some(WorkflowActivation::QueryTask(query)) => query
            .response_tx
            .send(query_answer())
            .map_err(|_| anyhow::anyhow!("the caller is gone")),
        other => anyhow::bail!("no query arrived: {other:?}"),
    }
}

/// A query that waits for a lost task still gets an answer when the run forgets the
/// task: from a worker at once if no task follows (`HasPendingWorkflowTask`,
/// `service/history/api/queryworkflow/api.go:147-183 @ v1.32.0`), and otherwise with
/// the task that follows.
#[tokio::test]
async fn a_query_behind_a_forgotten_task_is_answered() -> Result<()> {
    for admitted_since in [false, true] {
        let store = Arc::new(InMemoryStore::default());
        let namespace_id = NamespaceId::new();
        let before = restarted(store.clone()).await?;
        let (run_key, task) = sent_update(&before, namespace_id).await?;
        stop(before).await;

        let after = restarted(store.clone()).await?;
        if admitted_since {
            admit(&after, namespace_id, "new").await?;
        }
        let worker = async {
            until_a_query_waits(&after, run_key).await?;
            let error = after
                .complete_workflow_task(completion(task, vec![reject("lost")]))
                .await
                .expect_err("the run lost the update");
            assert!(is_missing_task(&error), "{error:#}");
            if !admitted_since {
                return answer_query(&after, namespace_id).await;
            }
            let next = poll(&after, namespace_id, 200).await?;
            assert!(next.is_some(), "the new update gets a task");
            // The task's transport takes the waiting query from here.
            for query in after.buffered_queries().drain_all(run_key) {
                query
                    .response_tx
                    .send(query_answer())
                    .map_err(|_| anyhow::anyhow!("the caller is gone"))?;
            }
            Ok(())
        };
        let (answer, worked) = tokio::join!(ask(&after, namespace_id, 3_000), worker);
        worked?;
        assert_eq!(answer?, query_answer(), "admitted_since={admitted_since}");
    }
    Ok(())
}

/// A query doesn't wait for a task that was lost before a worker started it. A poll
/// finds that task gone, so nothing would ever release the query.
#[tokio::test]
async fn a_query_does_not_wait_for_a_task_that_no_worker_can_get() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = restarted(store.clone()).await?;
    start(&before, namespace_id).await?;
    let first = poll(&before, namespace_id, 200)
        .await?
        .expect("the first workflow task");
    before
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    admit(&before, namespace_id, "lost").await?;
    stop(before).await;

    let after = restarted(store.clone()).await?;
    let (answer, worked) = tokio::join!(
        ask(&after, namespace_id, 3_000),
        answer_query(&after, namespace_id)
    );
    worked?;
    assert_eq!(answer?, query_answer());
    Ok(())
}

/// No worker can answer a query before the run's first workflow task has completed. If
/// the only task so far is forgotten, the query waits for the next one
/// (`service/history/api/queryworkflow/api.go:153 @ v1.32.0`).
#[tokio::test]
async fn a_query_keeps_waiting_for_the_runs_first_task() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let before = restarted(store.clone()).await?;
    let request = StartRequest {
        workflow_start_delay: Some(Duration::hours(1)),
        ..start_request(namespace_id)
    };
    let run_key = request.run_key;
    before.start_workflow(request).await?;
    admit(&before, namespace_id, "lost").await?;
    let task = poll(&before, namespace_id, 200)
        .await?
        .expect("the update's task doesn't wait for the delay");
    stop(before).await;

    let after = restarted(store.clone()).await?;
    let worker = async {
        until_a_query_waits(&after, run_key).await?;
        let error = after
            .complete_workflow_task(completion(task, vec![reject("lost")]))
            .await
            .expect_err("the run lost the update");
        assert!(is_missing_task(&error), "{error:#}");
        assert!(poll_any(&after, namespace_id, 200).await?.is_none());
        assert!(after.buffered_queries().has_buffered(run_key));
        anyhow::Ok(())
    };
    let (answer, worked) = tokio::join!(ask(&after, namespace_id, 1_000), worker);
    worked?;
    let error = answer.expect_err("no worker takes the query");
    assert!(error.is::<tokeira_runtime::QueryTimedOut>(), "{error:#}");
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 12, ..ProptestConfig::default() })]

    // Feature: admitted-updates-after-restart, Property 2: A lost update's retry is a new update
    #[test]
    fn a_lost_updates_retry_is_a_new_update(
        lost in 1usize..4,
        held in 0usize..4,
        first_task_done in any::<bool>(),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async move {
            let store = Arc::new(InMemoryStore::default());
            let namespace_id = NamespaceId::new();
            let before = runtime(store.clone());
            start(&before, namespace_id).await.unwrap();
            // The lost updates ride the run's first task, or get a speculative
            // task of their own once it is done.
            if first_task_done {
                let first = poll(&before, namespace_id, 200).await.unwrap().unwrap();
                before.complete_workflow_task(completion(first, Vec::new())).await.unwrap();
            }
            for index in 0..lost {
                admit(&before, namespace_id, &format!("lost-{index}")).await.unwrap();
            }
            stop(before).await;

            let after = restarted(store.clone()).await.unwrap();
            for index in 0..held {
                admit(&after, namespace_id, &format!("held-{index}")).await.unwrap();
            }
            for index in 0..lost {
                let answer = retry_while_working(&after, namespace_id, &format!("lost-{index}"))
                    .await
                    .unwrap();
                assert!(completed_with_its_result(&answer), "{answer:?}");
            }
        });
    }
}
