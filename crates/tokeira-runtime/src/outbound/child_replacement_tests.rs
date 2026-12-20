//! Replacement keeps destination publication indivisible and source authority live.

use super::*;
use crate::{DeliveryPhase, OutboundDeliveryReference, outbound::driver::Attempt};
use tokeira_storage::{DeliveryGuard, IntentKind, OperationRow, WriteFence};

fn replacing_command(f: &Fixture) -> WorkflowCommand {
    let mut command = f.child_command(Vec::new());
    if let WorkflowCommand::StartChildWorkflow { reuse_policy, .. } = &mut command {
        *reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    }
    command
}

async fn pending(f: &Fixture) -> OperationRow {
    tokeira_storage::derive_operations(&state(&f.repo, f.source.run_key).await, ShardId(0))
        .unwrap()
        .into_iter()
        .find(|r| r.incarnation.key.kind == tokeira_kernel::OperationKind::ChildStart)
        .unwrap()
}

async fn drive(f: &Fixture, row: OperationRow) -> Result<()> {
    f.publisher()
        .drive_outbound_operation(
            row,
            Attempt::capture(&f.owner, ShardId(0)).unwrap(),
            &f.owner,
        )
        .await
}

async fn chosen(f: &Fixture, row: &OperationRow) -> RunKey {
    let source = state(&f.repo, f.source.run_key).await;
    let seed =
        &source.outbound.as_ref().unwrap().child_seeds[&row.incarnation.key.initiating_event];
    RunKey::derive(
        f.target.namespace_id,
        &f.target.workflow_id,
        seed.child_run_id,
    )
}

async fn fixture(seed: u64) -> Fixture {
    let f = Fixture::new(seed).await;
    applied(
        f.lane
            .submit(f.target.run_key, Command::Start(f.target.clone()))
            .await
            .unwrap(),
    );
    f.complete(&f.source, vec![replacing_command(&f)]).await;
    f
}

async fn seed_only(f: &Fixture) -> OperationRow {
    f.repo.fail_outbound_before.store(1, Ordering::SeqCst);
    let row = pending(f).await;
    assert!(drive(f, row.clone()).await.is_err());
    row
}

fn assert_terminate(history: &[tokeira_kernel::HistoryEvent], new_run: RunId) {
    let HistoryEventKind::WorkflowExecutionTerminated {
        reason,
        identity,
        details,
        ..
    } = &history.last().unwrap().kind
    else {
        panic!("termination");
    };
    assert_eq!(reason, "TerminateIfRunning WorkflowIdReusePolicy");
    assert_eq!(identity, "history-service");
    let payload = &details.as_ref().unwrap().0[0];
    assert_eq!(
        payload.metadata.get("encoding").unwrap().as_slice(),
        b"json/plain"
    );
    assert_eq!(
        serde_json::from_slice::<String>(&payload.data).unwrap(),
        format!("terminated by new runID: {}", new_run.0)
    );
}

#[tokio::test(start_paused = true)]
async fn child_replacement_is_one_commit_and_describe_sees_both_sides() {
    Box::pin(replace_child()).await;
}

async fn replace_child() {
    let f = fixture(8401).await;
    let row = seed_only(&f).await;
    let child = chosen(&f, &row).await;
    let before = state(&f.repo, f.target.run_key).await;
    f.repo.child_pair_calls.store(0, Ordering::SeqCst);
    f.repo.hold_child_pair.store(true, Ordering::SeqCst);
    let publisher = f.publisher();
    let owner = f.owner.clone();
    let task = tokio::spawn(async move {
        publisher
            .drive_outbound_operation(row, Attempt::capture(&owner, ShardId(0)).unwrap(), &owner)
            .await
    });
    f.repo.child_pair_entered.notified().await;
    assert_eq!(state(&f.repo, f.target.run_key).await, before);
    assert_eq!(
        f.repo
            .find_latest_run(f.target.namespace_id, &f.target.workflow_id)
            .await
            .unwrap(),
        Some(f.target.run_key)
    );
    assert_eq!(f.repo.load_run(child).await.unwrap(), LoadedRun::Absent);
    f.repo.child_pair_release.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(f.repo.child_pair_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        state(&f.repo, f.target.run_key).await.status,
        tokeira_types::ExecutionStatus::Terminated
    );
    assert_eq!(
        f.repo
            .find_latest_run(f.target.namespace_id, &f.target.workflow_id)
            .await
            .unwrap(),
        Some(child)
    );
    let created = state(&f.repo, child).await;
    assert!(created.pending_workflow_task.is_none());
    assert_terminate(
        &f.repo.read_history(f.target.run_key, 0, 100).await.unwrap(),
        created.run_id,
    );
    let parent = state(&f.repo, f.source.run_key).await;
    assert_eq!(
        parent.children[&created.parent_initiated_event_id].child_run_id,
        Some(created.run_id)
    );
    let release = tokeira_storage::derive_operations(&parent, ShardId(0))
        .unwrap()
        .into_iter()
        .find(|r| r.incarnation.key.kind == tokeira_kernel::OperationKind::ChildRelease)
        .unwrap();
    drive(&f, release).await.unwrap();
    assert!(state(&f.repo, child).await.pending_workflow_task.is_some());
}

#[tokio::test(start_paused = true)]
async fn child_replacement_refusal_preserves_both_runs_and_unknown_reply_confirms_once() {
    Box::pin(refuse_and_retry_replacement()).await;
}

async fn refuse_and_retry_replacement() {
    let f = fixture(8402).await;
    let row = seed_only(&f).await;
    let before = f.repo.inner.snapshot().await.unwrap();
    f.repo.fail_outbound_before.store(1, Ordering::SeqCst);
    assert!(drive(&f, row.clone()).await.is_err());
    assert_eq!(f.repo.inner.snapshot().await.unwrap(), before);
    f.repo.lose_outbound_reply.store(1, Ordering::SeqCst);
    assert!(drive(&f, row.clone()).await.is_err());
    let child = chosen(&f, &row).await;
    let history = f.repo.read_history(child, 0, 100).await.unwrap();
    let old_history = f.repo.read_history(f.target.run_key, 0, 100).await.unwrap();
    let pair_calls = f.repo.child_pair_calls.load(Ordering::SeqCst);
    let initiation = row.incarnation.key.initiating_event;
    drive(&f, row).await.unwrap();
    assert_eq!(f.repo.child_pair_calls.load(Ordering::SeqCst), pair_calls);
    assert_eq!(f.repo.read_history(child, 0, 100).await.unwrap(), history);
    assert_eq!(
        f.repo.read_history(f.target.run_key, 0, 100).await.unwrap(),
        old_history
    );
    assert_eq!(
        state(&f.repo, f.source.run_key).await.children[&initiation].child_run_id,
        Some(state(&f.repo, child).await.run_id)
    );
}

#[tokio::test(start_paused = true)]
async fn child_replacement_size_fallback_and_interrupted_terminate_resume() {
    Box::pin(resume_replacement()).await;
}

async fn resume_replacement() {
    for size_refusal in [false, true] {
        let f = fixture(if size_refusal { 8403 } else { 8404 }).await;
        let row = seed_only(&f).await;
        let child = chosen(&f, &row).await;
        if size_refusal {
            f.repo.refuse_pair.store(true, Ordering::SeqCst);
            drive(&f, row.clone()).await.unwrap();
        } else {
            let before = state(&f.repo, f.target.run_key).await;
            let seed = state(&f.repo, f.source.run_key)
                .await
                .outbound
                .unwrap()
                .child_seeds[&row.incarnation.key.initiating_event]
                .clone();
            let mut request = RequestContext::unattributed(f.source.now);
            request.request_id.0 =
                format!("child-replace:{}:{:?}", seed.request_id.0, f.target.run_key);
            let close = BasicKernel
                .apply(
                    LoadedRun::Existing(before),
                    Command::Terminate(tokeira_kernel::TerminateRequest {
                        first_execution_run_id: None,
                        reason: "TerminateIfRunning WorkflowIdReusePolicy".into(),
                        identity: "history-service".into(),
                        details: None,
                        links: Vec::new(),
                        request,
                        now: f.source.now,
                    }),
                )
                .unwrap();
            applied(
                f.repo
                    .inner
                    .commit_outbound_transition(
                        f.target.run_key,
                        close,
                        DeliveryGuard::ChildStart {
                            incarnation: row.incarnation,
                            expected_current: Some(f.target.run_key),
                        },
                        WriteFence::Unfenced,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(f.repo.load_run(child).await.unwrap(), LoadedRun::Absent);
        assert!(!state(&f.repo, f.target.run_key).await.is_open());
        let terminated = f.repo.read_history(f.target.run_key, 0, 100).await.unwrap();
        drive(&f, row).await.unwrap();
        let created = state(&f.repo, child).await;
        assert!(created.is_open());
        assert_eq!(
            f.repo
                .find_latest_run(f.target.namespace_id, &f.target.workflow_id)
                .await
                .unwrap(),
            Some(child)
        );
        assert_eq!(
            f.repo.read_history(f.target.run_key, 0, 100).await.unwrap(),
            terminated
        );
        if size_refusal {
            assert_terminate(&terminated, created.run_id);
        } else {
            assert!(matches!(
                terminated.last().unwrap().kind,
                HistoryEventKind::WorkflowExecutionTerminated { details: None, .. }
            ));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn child_replacement_contender_re_resolves_on_next_attempt() {
    Box::pin(retry_competing_replacement()).await;
}

async fn retry_competing_replacement() {
    let f = fixture(8405).await;
    let row = seed_only(&f).await;
    let child = chosen(&f, &row).await;
    let mut contender = f.target.clone();
    contender.run_id = RunId::new();
    contender.run_key = RunKey::derive(
        contender.namespace_id,
        &contender.workflow_id,
        contender.run_id,
    );
    contender.request.request_id.0 = "contender".into();
    let closing = BasicKernel
        .apply(
            LoadedRun::Existing(state(&f.repo, f.target.run_key).await),
            Command::Terminate(crate::runtime::replacement_termination(
                contender.run_id,
                RequestContext::unattributed(f.source.now),
                f.source.now,
            )),
        )
        .unwrap();
    let start = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(contender.clone()))
        .unwrap();
    *f.repo.contender_pair.lock().unwrap() = Some((closing, start));
    assert!(drive(&f, row.clone()).await.is_err());
    assert_eq!(f.repo.load_run(child).await.unwrap(), LoadedRun::Absent);
    assert!(state(&f.repo, contender.run_key).await.is_open());
    drive(&f, row).await.unwrap();
    assert!(!state(&f.repo, contender.run_key).await.is_open());
    assert!(state(&f.repo, child).await.is_open());
}

#[tokio::test(start_paused = true)]
async fn child_replacement_parent_id_retries_without_effect_then_disappears_on_close() {
    let mut f = Fixture::new(8406).await;
    f.target = f.source.clone();
    let before = f.complete(&f.source, vec![replacing_command(&f)]).await;
    let row = pending(&f).await;
    let error = drive(&f, row.clone()).await.unwrap_err();
    assert_eq!(error.to_string(), "child start is waiting for its parent");
    crate::outbound::driver::tests::assert_retrying(error).await;
    let after = state(&f.repo, f.source.run_key).await;
    assert!(after.is_open());
    assert_eq!(after.last_event_id, before.last_event_id);
    assert_eq!(f.repo.child_pair_calls.load(Ordering::SeqCst), 0);
    assert_eq!(pending(&f).await.incarnation, row.incarnation);
    let child = chosen(&f, &row).await;
    assert_eq!(f.repo.load_run(child).await.unwrap(), LoadedRun::Absent);
    let snapshot = f.repo.inner.snapshot().await.unwrap();
    let error = f
        .publisher()
        .receive_outbound(
            &OutboundDeliveryReference {
                authority: DeliveryGuard::Operation {
                    incarnation: row.incarnation,
                },
                source_fence: WriteFence::Unfenced,
                phase: DeliveryPhase::ChildReplace,
                destination: f.source.run_key,
                destination_home: ShardId(0),
            },
            Attempt::capture(&f.owner, ShardId(0)).unwrap(),
            &f.owner,
        )
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "child start is waiting for its parent");
    assert_eq!(f.repo.inner.snapshot().await.unwrap(), snapshot);
    applied(
        f.lane
            .submit(
                f.source.run_key,
                Command::Signal(tokeira_kernel::SignalRequest {
                    signal_name: "finish".into(),
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request: RequestContext::unattributed(f.source.now),
                    now: f.source.now,
                }),
            )
            .await
            .unwrap(),
    );
    let closed = f
        .complete(
            &f.source,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        )
        .await;
    assert!(
        tokeira_storage::derive_operations(&closed, ShardId(0))
            .unwrap()
            .is_empty()
    );
    assert_eq!(f.repo.load_run(child).await.unwrap(), LoadedRun::Absent);
}

#[tokio::test(start_paused = true)]
async fn child_replacement_retains_incumbents_parent_and_child_close_obligations() {
    let mut f = Fixture::new(8407).await;
    let grandparent = request("grandparent", 8408);
    f.target.parent_run_key = Some(grandparent.run_key);
    f.target.parent_run_id = Some(grandparent.run_id);
    f.target.parent_workflow_id = Some(grandparent.workflow_id);
    f.target.parent_initiated_event_id = 1;
    applied(
        f.lane
            .submit(f.target.run_key, Command::Start(f.target.clone()))
            .await
            .unwrap(),
    );
    applied(
        f.lane
            .submit(
                f.target.run_key,
                Command::ParentChildStartRecorded(
                    tokeira_kernel::ParentChildStartRecordedRequest {
                        parent_run_key: grandparent.run_key,
                        initiating_event: 1,
                        first_child_run_id: f.target.run_id,
                        parent_started_event_id: 2,
                        now: f.target.now,
                    },
                ),
            )
            .await
            .unwrap(),
    );
    let mut command = f.child_command(Vec::new());
    if let WorkflowCommand::StartChildWorkflow {
        child_workflow_id, ..
    } = &mut command
    {
        *child_workflow_id = WorkflowId("grandchild".into());
    }
    f.complete(&f.target, vec![command]).await;
    f.complete(&f.source, vec![replacing_command(&f)]).await;
    drive(&f, pending(&f).await).await.unwrap();
    let closed = state(&f.repo, f.target.run_key).await;
    assert!(!closed.is_open());
    let rows = f
        .repo
        .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
        .await
        .unwrap()
        .rows;
    let kinds: Vec<_> = rows
        .iter()
        .filter(|r| r.key.source_run == closed.run_key)
        .map(|r| r.key.kind)
        .collect();
    assert!(kinds.contains(&IntentKind::ChildResult));
    assert!(kinds.contains(&IntentKind::ParentClose));
}
