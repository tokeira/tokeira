//! Replacement histories and delivery are observed on both sides of the pair write.

use super::*;
use tokeira_runtime::{SignalWithStartResult, UpdateWaitPolicy};

fn current_request(workflow: &str) -> StartRequest {
    let mut start = request(workflow);
    start.now = OffsetDateTime::now_utc();
    start.request.received_at = start.now;
    start
}

fn replacement(old: &StartRequest, id: &str) -> StartRequest {
    let mut next = old.clone();
    next.run_id = RunId::new();
    next.run_key = RunKey::derive(next.namespace_id, &next.workflow_id, next.run_id);
    next.request.request_id = RequestId(id.into());
    next.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
    next
}

async fn call_replacement(
    caller: &TokeiraRuntime<ExplorationRepo>,
    next: StartRequest,
    kind: u8,
) -> Result<RunId> {
    match kind {
        0 => match Box::pin(caller.start_workflow_with_policy(next)).await? {
            StartWorkflowResult::Started { run_id, .. } => Ok(run_id),
            result => panic!("expected replacement, got {result:?}"),
        },
        1 => Ok(Box::pin(caller.execute_multi_operation(
            next.clone(),
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update".to_string(),
                "name".to_string(),
                Payloads::default(),
            ),
            RequestContext::unattributed(next.now),
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        ))
        .await?
        .run_id),
        _ => {
            let mut signal = super::super::signal_with_start_request(
                next.namespace_id,
                next.workflow_id.clone(),
                &next.request.request_id.0,
            );
            signal.run_key = next.run_key;
            signal.run_id = next.run_id;
            signal.now = next.now;
            signal.conflict_policy = next.conflict_policy;
            match Box::pin(caller.signal_with_start_workflow(signal)).await? {
                SignalWithStartResult::Started { run_id, .. } => Ok(run_id),
                result => panic!("expected replacement, got {result:?}"),
            }
        }
    }
}

async fn assert_replaced(repo: &ExplorationRepo, old: &StartRequest, next: RunId) -> Result<()> {
    let state = existing(&repo.inner, old.run_key).await?;
    assert_eq!(state.status, ExecutionStatus::Terminated);
    let new_key = RunKey::derive(old.namespace_id, &old.workflow_id, next);
    assert_eq!(
        existing(&repo.inner, new_key).await?.status,
        ExecutionStatus::Running
    );
    assert_eq!(
        repo.inner
            .resolve_execution(&ExecutionRef {
                namespace_id: old.namespace_id,
                workflow_id: old.workflow_id.clone(),
                run_id: None
            })
            .await?,
        Some(new_key)
    );
    let history = repo.inner.read_history(old.run_key, 0, 100).await?;
    let HistoryEventKind::WorkflowExecutionTerminated {
        reason,
        identity,
        details,
        ..
    } = &history.last().expect("termination").kind
    else {
        panic!("expected termination")
    };
    assert_eq!(reason, "TerminateIfRunning WorkflowIdReusePolicy");
    assert_eq!(identity, "history-service");
    let details = details.as_ref().expect("new run details");
    assert_eq!(details.0.len(), 1);
    assert_eq!(
        details.0[0].metadata.get("encoding").map(Vec::as_slice),
        Some(b"json/plain".as_slice())
    );
    assert_eq!(
        details.0[0].data,
        serde_json::to_vec(&format!("terminated by new runID: {}", next.0))?
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_pair_is_visible_to_describe_and_contender_before_reply() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let contender = runtime(repo.clone());
    let old = current_request("replace-describe");
    caller.start_workflow(old.clone()).await?;
    let next = replacement(&old, "replacement");
    let (committed, resume) = repo.pause_after_close(old.run_key);
    *repo.fail_any_start.lock().unwrap() = true;
    let submitted = next.clone();
    let task = tokio::spawn(async move { caller.start_workflow_with_policy(submitted).await });
    committed.await?;
    assert_replaced(&repo, &old, next.run_id).await?;
    let mut competing = replacement(&old, "contender");
    competing.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
    assert!(
        matches!(contender.start_workflow_with_policy(competing).await?,
        StartWorkflowResult::UsedExisting { run_id, .. } if run_id == next.run_id)
    );
    resume.send(()).unwrap();
    assert!(
        matches!(task.await??, StartWorkflowResult::Started { run_id, .. } if run_id == next.run_id)
    );
    assert_eq!(*repo.pair_keys.lock().unwrap(), vec![next.run_key]);
    assert!(
        matches!(contender.start_workflow_with_policy(next.clone()).await?,
        StartWorkflowResult::Deduped { run_id, .. } if run_id == next.run_id)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_pair_refusal_and_failure_leave_both_runs_unchanged() -> Result<()> {
    for (mode, kind) in [2, 3]
        .into_iter()
        .flat_map(|mode| (0..3).map(move |kind| (mode, kind)))
    {
        let repo = Arc::new(ExplorationRepo::default());
        let caller = runtime(repo.clone());
        let old = current_request("replace-refused");
        caller.start_workflow(old.clone()).await?;
        let before = existing(&repo.inner, old.run_key).await?;
        let history = repo.inner.read_history(old.run_key, 0, 100).await?;
        *repo.pair_mode.lock().unwrap() = mode;
        let next = replacement(&old, "replacement");
        let error = call_replacement(&caller, next.clone(), kind)
            .await
            .unwrap_err();
        if mode == 3 {
            let attempts = repo.pair_keys.lock().unwrap().len();
            if kind == 2 {
                // A signal-with-start goes on until its deadline
                // (`service/history/handler.go:1014-1042 @ v1.32.0`).
                assert!(attempts > 8, "{attempts}");
            } else {
                // v1.32.0 makes a start eight times
                // (`common/util.go:45-56 @ v1.32.0`); an update-with-start
                // gets as many here by choice.
                assert_eq!(attempts, 8);
            }
            assert!(!error.to_string().contains(&old.run_key.0.to_string()));
            assert!(!error.to_string().contains("injected pair refusal"));
        }
        assert_eq!(existing(&repo.inner, old.run_key).await?, before);
        assert_eq!(repo.inner.read_history(old.run_key, 0, 100).await?, history);
        assert!(matches!(
            repo.inner.load_run(next.run_key).await?,
            LoadedRun::Absent
        ));
        assert_eq!(
            repo.inner
                .resolve_execution(&ExecutionRef {
                    namespace_id: old.namespace_id,
                    workflow_id: old.workflow_id.clone(),
                    run_id: None
                })
                .await?,
            Some(old.run_key)
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_re_resolves_when_contender_moves_current_before_pair() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let contender = runtime(repo.clone());
    let old = current_request("replace-race");
    caller.start_workflow(old.clone()).await?;
    let next = replacement(&old, "replacement");
    let (entered, at_pair) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *repo.pair_before_pause.lock().unwrap() = Some((entered, resumed));
    let submitted = next.clone();
    let task = tokio::spawn(async move { caller.start_workflow_with_policy(submitted).await });
    at_pair.await?;
    let competing = replacement(&old, "contender");
    contender
        .start_workflow_with_policy(competing.clone())
        .await?;
    resume.send(()).unwrap();
    assert!(
        matches!(task.await??, StartWorkflowResult::Started { run_id, .. } if run_id == next.run_id)
    );
    assert_replaced(&repo, &competing, next.run_id).await?;
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 3);
    Ok(())
}

/// A lost replacement applies the policies again even when the run that won
/// records this call's request ID: v1.32.0 replaces a running workflow by
/// updating it, and compares request IDs only when a create loses
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:117-151, 291-305
/// @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn lost_signal_with_start_replacement_ignores_the_winners_request_id() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let contender = runtime(repo.clone());
    let old = current_request("replace-same-id");
    caller.start_workflow(old.clone()).await?;
    let next = replacement(&old, "same-id");
    let (entered, at_pair) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *repo.pair_before_pause.lock().unwrap() = Some((entered, resumed));
    let submitted = next.clone();
    let task = tokio::spawn(async move { call_replacement(&caller, submitted, 2).await });
    at_pair.await?;
    let competing = replacement(&old, "same-id");
    contender
        .start_workflow_with_policy(competing.clone())
        .await?;
    resume.send(()).unwrap();
    assert_eq!(task.await??, next.run_id);
    assert_replaced(&repo, &competing, next.run_id).await?;
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 3);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_size_refusal_alone_uses_two_commits() -> Result<()> {
    for (fail_start, kind) in [false, true]
        .into_iter()
        .flat_map(|fail| (0..3).map(move |kind| (fail, kind)))
    {
        let repo = Arc::new(ExplorationRepo::default());
        let caller = runtime(repo.clone());
        let old = current_request("replace-size");
        caller.start_workflow(old.clone()).await?;
        *repo.pair_mode.lock().unwrap() = 1;
        *repo.fail_any_start.lock().unwrap() = fail_start;
        let next = replacement(&old, "replacement");
        let result = call_replacement(&caller, next.clone(), kind).await;
        assert_eq!(result.is_err(), fail_start);
        assert_eq!(
            existing(&repo.inner, old.run_key).await?.status,
            ExecutionStatus::Terminated
        );
        assert_eq!(repo.pair_keys.lock().unwrap().len(), 1);
        if fail_start {
            assert!(matches!(
                repo.inner.load_run(next.run_key).await?,
                LoadedRun::Absent
            ));
        } else {
            assert_replaced(&repo, &old, next.run_id).await?;
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_preserves_eager_task_and_terminate_event() -> Result<()> {
    for mode in [0, 1] {
        let repo = Arc::new(ExplorationRepo::default());
        let caller = runtime(repo.clone());
        let old = current_request("replace-eager");
        caller.start_workflow(old.clone()).await?;
        *repo.pair_mode.lock().unwrap() = mode;
        let mut next = replacement(&old, "replacement");
        next.eager_execution_accepted = true;
        next.request.caller_identity = Some("eager-worker".into());
        let StartWorkflowResult::Started {
            eager_workflow_task: Some(task),
            ..
        } = caller.start_workflow_with_policy(next.clone()).await?
        else {
            panic!("missing eager task")
        };
        assert_eq!(task.run_key, next.run_key);
        assert_eq!(task.token.started_event_id, 3);
        assert_replaced(&repo, &old, next.run_id).await?;
        assert!(
            caller
                .wft_timeout_tracking()
                .snapshot()
                .iter()
                .any(|entry| entry.run_key == next.run_key)
        );
        assert!(
            !caller
                .wft_timeout_tracking()
                .snapshot()
                .iter()
                .any(|entry| entry.run_key == old.run_key)
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_preserves_reserved_poll_handoff() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = Arc::new(runtime(repo.clone()));
    let old = current_request("replace-poll");
    caller.start_workflow(old.clone()).await?;
    let mut next = replacement(&old, "replacement");
    next.task_queue.0 = "replacement-queue".into();
    let queue = queue(next.namespace_id, &next.task_queue.0);
    let poll_caller = caller.clone();
    let poll_queue = queue.clone();
    let task = tokio::spawn(async move {
        poll_caller
            .poll_workflow_task(
                poll_queue,
                WorkerIdentity("parked-worker".into()),
                std::time::Duration::from_secs(5),
            )
            .await
    });
    while !caller.broker().queues_with_waiters().await.contains(&queue) {
        tokio::task::yield_now().await;
    }
    caller.start_workflow_with_policy(next.clone()).await?;
    let delivered = task.await??.expect("reserved task");
    assert_eq!(delivered.run_key, next.run_key);
    assert_eq!(delivered.token.started_event_id, 3);
    assert!(
        caller
            .broker()
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("other".into()),
                std::time::Duration::ZERO
            )
            .await?
            .is_none()
    );
    assert_replaced(&repo, &old, next.run_id).await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_update_is_admitted_in_the_pair() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let old = current_request("replace-update");
    caller.start_workflow(old.clone()).await?;
    let next = replacement(&old, "replacement");
    *repo.fail_any_start.lock().unwrap() = true;
    let result = caller
        .execute_multi_operation(
            next.clone(),
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update".to_string(),
                "name".to_string(),
                Payloads::default(),
            ),
            RequestContext::unattributed(next.now),
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await?;
    assert!(result.started);
    assert_eq!(result.run_id, next.run_id);
    assert!(
        existing(&repo.inner, next.run_key)
            .await?
            .admitted_updates
            .contains("update")
    );
    assert_replaced(&repo, &old, next.run_id).await?;
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_signal_same_attempt_resubmission_does_not_repeat_it() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let old = current_request("replace-signal");
    caller.start_workflow(old.clone()).await?;
    let mut next = super::super::signal_with_start_request(
        old.namespace_id,
        old.workflow_id.clone(),
        "replacement",
    );
    next.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
    next.run_key = RunKey::derive(next.namespace_id, &next.workflow_id, next.run_id);
    *repo.fail_any_start.lock().unwrap() = true;
    assert!(
        matches!(caller.signal_with_start_workflow(next.clone()).await?,
        SignalWithStartResult::Started { run_id, .. } if run_id == next.run_id)
    );
    assert_replaced(&repo, &old, next.run_id).await?;
    let history = repo.inner.read_history(next.run_key, 0, 100).await?;
    assert_eq!(history.len(), 3);
    assert!(
        matches!(&history[1].kind, HistoryEventKind::WorkflowExecutionSignaled { signal_name, .. } if signal_name == "sig")
    );
    assert!(matches!(
        caller.signal_with_start_workflow(next.clone()).await?,
        SignalWithStartResult::Signaled { run_id, .. } if run_id == next.run_id
    ));
    assert_eq!(
        repo.inner.read_history(next.run_key, 0, 100).await?,
        history
    );
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_signal_client_retry_replaces_again() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let old = current_request("replace-signal-client-retry");
    caller.start_workflow(old.clone()).await?;
    let first = replacement(&old, "same-request");
    call_replacement(&caller, first.clone(), 2).await?;
    let second = replacement(&first, "same-request");
    call_replacement(&caller, second.clone(), 2).await?;
    assert_replaced(&repo, &first, second.run_id).await?;
    for key in [first.run_key, second.run_key] {
        let history = repo.inner.read_history(key, 0, 100).await?;
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(
                    event.kind,
                    HistoryEventKind::WorkflowExecutionSignaled { .. }
                ))
                .count(),
            1
        );
    }
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn signal_start_request_is_describable_and_deduplicates_a_later_start() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let old = current_request("signal-start-request");
    caller.start_workflow(old.clone()).await?;
    let next = replacement(&old, "signal-start-request");
    call_replacement(&caller, next.clone(), 2).await?;
    let state = existing(&repo.inner, next.run_key).await?;
    let info = &state.request_id_infos[&next.request.request_id.0];
    assert_eq!(info.event_id, 1);
    assert_eq!(
        info.event_type,
        tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    );
    assert!(!info.buffered);
    let retry = replacement(&next, &next.request.request_id.0);
    assert!(matches!(caller.start_workflow_with_policy(retry).await?,
        StartWorkflowResult::Deduped { run_id, .. } if run_id == next.run_id));
    assert_eq!(repo.pair_keys.lock().unwrap().len(), 1);
    Ok(())
}
