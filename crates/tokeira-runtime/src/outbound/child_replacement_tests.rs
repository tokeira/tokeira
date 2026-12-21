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
                        DeliveryGuard::CurrentOperation {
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 3
    // A fork may reconnect both requests, but only the actual initiation owns the gate.
    #[test]
    fn reset_reconnects_copied_starts_only(
        seed in any::<u64>(),
        reverse in any::<bool>(),
        policy in 0u8..4,
        closed in any::<bool>()
    ) {
        executor().block_on(Box::pin(reconnect_case(seed, reverse, policy, closed)));
    }
}

async fn reconnect_case(seed: u64, reverse: bool, policy: u8, closed: bool) {
    let f = Fixture::new(seed).await;
    let mut other = f.child_command(vec![1]);
    if let WorkflowCommand::StartChildWorkflow { reuse_policy, .. } = &mut other {
        *reuse_policy = [
            WorkflowIdReusePolicy::AllowDuplicate,
            WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
            WorkflowIdReusePolicy::RejectDuplicate,
            WorkflowIdReusePolicy::TerminateIfRunning,
        ][usize::from(policy)];
    }
    let mut commands = vec![f.child_command(vec![0]), other];
    if reverse {
        commands.reverse();
    }
    let parent = f.complete(&f.source, commands).await;
    let mut starts = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
    if reverse {
        starts.reverse();
    }
    let actual = starts[0].incarnation.key.initiating_event;
    let sibling = starts[1].incarnation.key.initiating_event;
    drive(&f, starts[0].clone()).await.unwrap();
    let child = state(&f.repo, chosen(&f, &starts[0]).await).await;
    let fork_event_id = f.complete(&f.source, Vec::new()).await.last_event_id;
    if closed {
        terminal(&f, child.run_key).await;
    }
    let runtime = TokeiraRuntime::new_with_config(f.repo.clone(), RuntimeConfig::default());
    let next = reset_at(&f, &runtime, &f.source, fork_event_id).await;
    let _runtime = Fixture::advance_after_restart(runtime).await;
    let reset = state(&f.repo, next.run_key).await;
    assert_eq!(
        reset.children.get(&sibling).and_then(|c| c.child_run_id),
        Some(child.run_id)
    );
    assert!(
        !reset
            .outbound
            .as_ref()
            .unwrap()
            .child_releases
            .contains_key(&sibling)
    );
    if !closed {
        assert_eq!(reset.children[&actual].child_run_id, Some(child.run_id));
        let gate = state(&f.repo, child.run_key)
            .await
            .outbound
            .unwrap()
            .child_gate
            .unwrap();
        assert!(gate.released);
        assert_eq!(gate.initiating_event, actual);
    }
}

async fn reset_at(
    f: &Fixture,
    runtime: &TokeiraRuntime<Repository>,
    base: &StartRequest,
    fork: i64,
) -> StartRequest {
    let mut context = RequestContext::unattributed(base.now);
    context.request_id.0 = format!("reset-{}", base.run_id.0);
    let result = runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: base.namespace_id,
                workflow_id: base.workflow_id.clone(),
                run_id: Some(base.run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id: fork,
                new_run_id: RunId::new(),
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: true,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "child redirect".into(),
                request: context,
                now: base.now,
            },
        )
        .await
        .unwrap();
    let mut next = base.clone();
    next.run_id = result.successor_run_id;
    next.run_key = result.successor_run_key;
    assert_eq!(
        state(&f.repo, next.run_key).await.original_execution_run_id,
        Some(f.source.run_id)
    );
    next
}

async fn signal_and_finish(f: &Fixture, run: &StartRequest) -> i64 {
    applied(
        f.lane
            .submit(
                run.run_key,
                Command::Signal(tokeira_kernel::SignalRequest {
                    signal_name: "fork".into(),
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request: RequestContext::unattributed(run.now),
                    now: run.now,
                }),
            )
            .await
            .unwrap(),
    );
    f.complete(run, Vec::new()).await.last_event_id
}

async fn terminal(f: &Fixture, run: RunKey) {
    applied(
        f.lane
            .submit(
                run,
                Command::Terminate(tokeira_kernel::TerminateRequest {
                    first_execution_run_id: None,
                    reason: "closed".into(),
                    details: None,
                    identity: "test".into(),
                    links: Vec::new(),
                    request: RequestContext::unattributed(f.source.now),
                    now: f.source.now,
                }),
            )
            .await
            .unwrap(),
    );
}

async fn redirected_case(seed: u64, copied: bool, hops: usize, direct: bool) {
    let mut f = Fixture::new(seed).await;
    f.repo.hold_discovery.store(true, Ordering::SeqCst);
    let runtime = TokeiraRuntime::new_with_config(f.repo.clone(), RuntimeConfig::default());
    let parent = f
        .complete(
            &f.source,
            (0..4).map(|i| f.child_command(vec![i])).collect(),
        )
        .await;
    let (&id, entry) = parent.children.last_key_value().unwrap();
    assert_eq!(entry.child_workflow_id, f.target.workflow_id);
    f.target.parent_run_key = Some(f.source.run_key);
    f.target.parent_run_id = Some(f.source.run_id);
    f.target.parent_workflow_id = Some(f.source.workflow_id.clone());
    f.target.parent_namespace_id = Some(f.source.namespace_id);
    f.target.parent_initiated_event_id = id;
    applied(
        f.lane
            .submit(f.target.run_key, Command::Start(f.target.clone()))
            .await
            .unwrap(),
    );
    let fork = if copied {
        signal_and_finish(&f, &f.source).await
    } else {
        4
    };
    let mut next = reset_at(&f, &runtime, &f.source, fork).await;
    if !copied {
        let fresh = f.complete(&next, vec![f.child_command(vec![3])]).await;
        assert_eq!(fresh.children[&id].child_workflow_id, f.target.workflow_id);
    }
    for _ in 1..hops {
        let fork = signal_and_finish(&f, &next).await;
        next = reset_at(&f, &runtime, &next, fork).await;
    }
    let before = state(&f.repo, next.run_key).await;
    assert!(before.children[&id].child_run_id.is_none());
    assert!(
        !before
            .outbound
            .as_ref()
            .unwrap()
            .child_seeds
            .contains_key(&id)
    );
    assert_eq!(
        tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .len(),
        before.children.len()
    );
    terminal(&f, f.target.run_key).await;
    let intent = f
        .repo
        .inner
        .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
        .await
        .unwrap()
        .rows
        .into_iter()
        .find(|r| r.key.kind == IntentKind::ChildResult)
        .unwrap();
    let attempt = Attempt::capture(&f.owner, ShardId(0)).unwrap();
    if direct {
        let reference = OutboundDeliveryReference {
            authority: DeliveryGuard::Intent(intent.key),
            source_fence: WriteFence::Unfenced,
            phase: DeliveryPhase::ChildResult,
            destination: next.run_key,
            destination_home: ShardId(0),
        };
        assert_eq!(
            f.publisher()
                .receive_outbound(&reference, attempt.clone(), &f.owner)
                .await
                .is_ok(),
            copied
        );
    }
    f.publisher()
        .drive_outbound_intent(intent, attempt, &f.owner)
        .await
        .unwrap();
    assert!(f.repo.load_intent(intent.key).await.unwrap().is_none());
    let after = state(&f.repo, next.run_key).await;
    if copied {
        let mut expected = before.children;
        expected.remove(&id);
        assert_eq!(after.children, expected);
        let events = f
            .repo
            .read_history(next.run_key, before.last_event_id, 10)
            .await
            .unwrap();
        assert!(matches!(events[0].kind,
            HistoryEventKind::ChildWorkflowExecutionStarted {
                initiated_event_id, child_run_id, ..
            } if initiated_event_id == id && child_run_id == f.target.run_id
        ));
        assert!(matches!(events[1].kind,
            HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                initiated_event_id, started_event_id, ..
            } if initiated_event_id == id && started_event_id == events[0].event_id
        ));
    } else {
        assert_eq!(after, before);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 3
    // A result with no seed may fill in Started only across an unbroken sequence of copies.
    #[test]
    fn reset_checks_unseeded_results_at_every_hop(
        seed in any::<u64>(),
        copied in any::<bool>(),
        hops in 1usize..4,
        direct in any::<bool>()
    ) {
        executor().block_on(Box::pin(redirected_case(seed, copied, hops, direct)));
    }
}

#[tokio::test(start_paused = true)]
async fn reset_parent_close_honours_only_the_actual_initiation_after_deletion() {
    Box::pin(async {
        for abandon in [false, true] {
            let f = Fixture::new(8756).await;
            f.repo.hold_discovery.store(true, Ordering::SeqCst);
            let mut commands = vec![f.child_command(vec![1]), f.child_command(vec![2])];
            if let WorkflowCommand::StartChildWorkflow {
                parent_close_policy,
                ..
            } = &mut commands[usize::from(!abandon)]
            {
                *parent_close_policy = ParentClosePolicy::Abandon;
            }
            let parent = f.complete(&f.source, commands).await;
            let starts = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
            drive(&f, starts[0].clone()).await.unwrap();
            let target = chosen(&f, &starts[0]).await;
            let fork = f.complete(&f.source, Vec::new()).await.last_event_id;
            let runtime = TokeiraRuntime::new_with_config(f.repo.clone(), RuntimeConfig::default());
            let next = reset_at(&f, &runtime, &f.source, fork).await;
            let reset = state(&f.repo, next.run_key).await;
            for op in tokeira_storage::derive_operations(&reset, ShardId(0)).unwrap() {
                drive(&f, op).await.unwrap();
            }
            terminal(&f, next.run_key).await;
            let closed = state(&f.repo, next.run_key).await;
            f.repo
                .delete_run_for_bundle(
                    next.run_key,
                    ShardId(0),
                    tokeira_storage::DeleteRunRequest {
                        expected_seq: closed.transition_seq,
                        deleted_at: next.now,
                    },
                    WriteFence::Unfenced,
                )
                .await
                .unwrap();
            f.repo.purge_run(next.run_key).await.unwrap();
            let work = f
                .repo
                .inner
                .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
                .await
                .unwrap()
                .rows;
            let intent = work
                .into_iter()
                .find(|d| d.key.kind == IntentKind::ParentClose && d.key.source_run == next.run_key)
                .unwrap();
            f.publisher()
                .drive_outbound_intent(
                    intent,
                    Attempt::capture(&f.owner, ShardId(0)).unwrap(),
                    &f.owner,
                )
                .await
                .unwrap();
            assert!(f.repo.load_intent(intent.key).await.unwrap().is_none());
            assert_eq!(state(&f.repo, target).await.is_open(), abandon);
        }
    })
    .await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 3
    // An unused reservation yields to a related chain only for a copied initiation.
    #[test]
    fn reset_distinguishes_fresh_starts_and_unused_seeds(
        seed in any::<u64>(),
        copied in any::<bool>(),
        target in 0u8..3,
        own_gate in any::<bool>()
    ) {
        executor().block_on(Box::pin(reservation_case(seed, copied, target, own_gate)));
    }
}

async fn reservation_case(seed: u64, copied: bool, target: u8, own_gate: bool) {
    let mut f = Fixture::new(seed).await;
    f.repo.hold_discovery.store(true, Ordering::SeqCst);
    f.complete(&f.source, vec![f.child_command(vec![0])]).await;
    let fork = if copied {
        signal_and_finish(&f, &f.source).await
    } else {
        4
    };
    let runtime = TokeiraRuntime::new_with_config(f.repo.clone(), RuntimeConfig::default());
    let next = reset_at(&f, &runtime, &f.source, fork).await;
    if !copied {
        f.complete(&next, vec![f.child_command(vec![1])]).await;
    }
    let before = state(&f.repo, next.run_key).await;
    let mut rows = tokeira_storage::derive_operations(&before, ShardId(0)).unwrap();
    assert_eq!(rows.len(), 1);
    let row = rows.pop().unwrap();
    let id = row.incarnation.key.initiating_event;
    f.repo.fail_outbound_before.store(1, Ordering::SeqCst);
    assert!(drive(&f, row.clone()).await.is_err());
    let reserved = state(&f.repo, next.run_key)
        .await
        .outbound
        .unwrap()
        .child_seeds[&id]
        .child_run_id;
    if target != 0 {
        let parent = if target == 1 {
            f.source.clone()
        } else {
            request("other", seed)
        };
        f.target.parent_run_key = Some(parent.run_key);
        f.target.parent_namespace_id = Some(parent.namespace_id);
        f.target.parent_workflow_id = Some(parent.workflow_id);
        f.target.parent_run_id = Some(parent.run_id);
        f.target.parent_initiated_event_id = if own_gate { id } else { id + 1 };
        applied(
            f.lane
                .submit(f.target.run_key, Command::Start(f.target.clone()))
                .await
                .unwrap(),
        );
    }
    drive(&f, row).await.unwrap();
    let after = state(&f.repo, next.run_key).await;
    let outbound = after.outbound.as_ref().unwrap();
    if target == 0 {
        assert_eq!(after.children[&id].child_run_id, Some(reserved));
        assert_eq!(outbound.child_releases[&id].child_run_id, reserved);
    } else if copied && target == 1 {
        assert_eq!(after.children[&id].child_run_id, Some(f.target.run_id));
        assert!(!outbound.child_seeds.contains_key(&id));
        assert_eq!(outbound.child_releases.contains_key(&id), own_gate);
    } else {
        assert!(after.children.is_empty());
        assert!(outbound.child_releases.is_empty());
        let answers = f
            .repo
            .read_history(next.run_key, before.last_event_id, 10)
            .await
            .unwrap();
        assert!(answers.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::StartChildWorkflowExecutionFailed { initiated_event_id, cause, .. }
                if *initiated_event_id == id && cause == "WORKFLOW_ALREADY_EXISTS"
        )));
    }
}

#[tokio::test(start_paused = true)]
async fn child_retry_sees_own_creation_before_sibling_size_fallback() {
    Box::pin(async {
        let f = Fixture::new(8760).await;
        let parent = f
            .complete(
                &f.source,
                vec![f.child_command(vec![1]), replacing_command(&f)],
            )
            .await;
        let starts = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
        let first = starts[0].incarnation.key.initiating_event;
        let second = starts[1].incarnation.key.initiating_event;
        f.repo.fail_outbound_before.store(2, Ordering::SeqCst);
        f.repo.lose_outbound_reply.store(1, Ordering::SeqCst);
        assert!(drive(&f, starts[0].clone()).await.is_err());
        let incumbent = chosen(&f, &starts[0]).await;
        *f.repo.missed_probe.lock().unwrap() = Some(incumbent);
        drive(&f, starts[0].clone()).await.unwrap();
        let parent = state(&f.repo, f.source.run_key).await;
        assert_eq!(
            parent
                .children
                .get(&first)
                .and_then(|entry| entry.child_run_id),
            Some(state(&f.repo, incumbent).await.run_id)
        );
        assert!(parent.children[&second].child_run_id.is_none());
        f.repo.refuse_pair.store(true, Ordering::SeqCst);
        drive(&f, starts[1].clone()).await.unwrap();
        let replacement = chosen(&f, &starts[1]).await;
        assert_eq!(
            f.repo.load_run(replacement).await.unwrap(),
            LoadedRun::Absent
        );
        let intent = f
            .repo
            .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
            .await
            .unwrap()
            .rows
            .into_iter()
            .find(|d| d.key.source_run == incumbent && d.key.kind == IntentKind::ChildResult)
            .unwrap();
        f.publisher()
            .drive_outbound_intent(
                intent,
                Attempt::capture(&f.owner, ShardId(0)).unwrap(),
                &f.owner,
            )
            .await
            .unwrap();
        assert!(f.repo.load_intent(intent.key).await.unwrap().is_none());
        drive(&f, starts[1].clone()).await.unwrap();
        let parent = state(&f.repo, f.source.run_key).await;
        assert!(!parent.children.contains_key(&first));
        let child = state(&f.repo, replacement).await;
        assert_eq!(parent.children[&second].child_run_id, Some(child.run_id));
        assert_eq!(child.parent_initiated_event_id, second);
        assert_terminate(
            &f.repo.read_history(incumbent, 0, 100).await.unwrap(),
            child.run_id,
        );
        let releases = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].incarnation.key.initiating_event, second);
        drive(&f, releases[0].clone()).await.unwrap();
        assert!(
            state(&f.repo, replacement)
                .await
                .pending_workflow_task
                .is_some()
        );
    })
    .await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 1
    // The second target commit sees the first run's actual status even before its result arrives.
    #[test]
    fn child_reuse_matches_target_at_delivery(
        seed in any::<u64>(), reverse in any::<bool>(), status in 0u8..6,
        age in prop_oneof![Just(0), 1i64..1000, Just(1000), 1001i64..3000], other_namespace in any::<bool>(),
    ) {
        executor().block_on(Box::pin(async {
            for policy in [
                WorkflowIdReusePolicy::AllowDuplicate,
                WorkflowIdReusePolicy::RejectDuplicate,
                WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
                WorkflowIdReusePolicy::TerminateIfRunning,
            ] {
                reuse_case(seed, reverse, status, age, other_namespace, policy).await;
            }
        }));
    }

    // Feature: v132-child-workflow-ids, Property 5
    // An external command reaches only its selected run and checks that run's exact parent.
    #[test]
    fn external_targeting_checks_parent_and_closed_precedence(
        seed in any::<u64>(), pinned in 0u8..3, parent in 0u8..4,
        signal_only in any::<bool>(), cancel_only in any::<bool>(), close_before_retry in any::<bool>()
    ) {
        executor().block_on(Box::pin(external_case(seed, pinned, parent, signal_only, cancel_only, close_before_retry)));
    }
}

async fn reuse_case(
    seed: u64,
    reverse: bool,
    status: u8,
    age: i64,
    other_namespace: bool,
    policy: WorkflowIdReusePolicy,
) {
    let f = Fixture::new(seed).await;
    let mut second = f.child_command(vec![2]);
    if let WorkflowCommand::StartChildWorkflow {
        reuse_policy,
        namespace_id,
        ..
    } = &mut second
    {
        *reuse_policy = policy;
        if other_namespace {
            *namespace_id = tokeira_types::NamespaceId::new();
        }
    }
    let mut commands = vec![f.child_command(vec![1]), second];
    if reverse {
        commands.reverse();
    }
    let parent = f.complete(&f.source, commands).await;
    let mut starts = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
    assert_eq!(starts.len(), 2);
    if reverse {
        starts.reverse();
    }
    let publisher = |at| {
        f.publisher()
            .with_clock(Arc::new(WorkerClock(Mutex::new(at))))
    };
    let attempt = || Attempt::capture(&f.owner, ShardId(0)).unwrap();
    publisher(f.source.now)
        .drive_outbound_operation(starts[0].clone(), attempt(), &f.owner)
        .await
        .unwrap();
    let first_id = starts[0].incarnation.key.initiating_event;
    let second_id = starts[1].incarnation.key.initiating_event;
    let first = chosen(&f, &starts[0]).await;
    let incumbent = state(&f.repo, first).await;
    let mut child = f.target.clone();
    child.run_key = first;
    child.run_id = incumbent.run_id;
    child.now = f.source.now;
    let release =
        tokeira_storage::derive_operations(&state(&f.repo, f.source.run_key).await, ShardId(0))
            .unwrap()
            .into_iter()
            .find(|r| r.incarnation.key.kind == tokeira_kernel::OperationKind::ChildRelease)
            .unwrap();
    drive(&f, release).await.unwrap();
    match status {
        0 => {}
        1 => {
            f.complete(
                &child,
                vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }],
            )
            .await;
        }
        2 => {
            f.complete(
                &child,
                vec![WorkflowCommand::FailWorkflow {
                    failure: Payload::new(b"failure".to_vec()),
                }],
            )
            .await;
        }
        3 => {
            f.complete(
                &child,
                vec![WorkflowCommand::CancelWorkflow { details: None }],
            )
            .await;
        }
        4 => terminal(&f, first).await,
        _ => {
            applied(
                f.lane
                    .submit(
                        first,
                        Command::WorkflowExecutionTimedOut(
                            tokeira_kernel::WorkflowExecutionTimedOutRequest {
                                timeout_type: tokeira_kernel::WorkflowTimeoutType::RunTimeout,
                                retry_state: tokeira_kernel::RetryState::RetryPolicyNotSet,
                                new_execution_run_id: None,
                                now: f.source.now,
                            },
                        ),
                    )
                    .await
                    .unwrap(),
            );
        }
    }
    let before = state(&f.repo, first).await;
    let now = f.source.now + Duration::milliseconds(age);
    publisher(now)
        .drive_outbound_operation(starts[1].clone(), attempt(), &f.owner)
        .await
        .unwrap();
    let replace =
        !other_namespace && status == 0 && policy == WorkflowIdReusePolicy::TerminateIfRunning;
    let allowed = other_namespace
        || match policy {
            WorkflowIdReusePolicy::AllowDuplicate => status != 0,
            WorkflowIdReusePolicy::AllowDuplicateFailedOnly => status >= 2,
            WorkflowIdReusePolicy::RejectDuplicate => false,
            WorkflowIdReusePolicy::TerminateIfRunning => true,
        };
    let after = state(&f.repo, f.source.run_key).await;
    assert_eq!(
        after.children[&first_id].child_run_id,
        Some(incumbent.run_id)
    );
    let history = f.repo.read_history(f.source.run_key, 0, 64).await.unwrap();
    let mut answers = Vec::new();
    for event in history {
        match event.kind {
            HistoryEventKind::ChildWorkflowExecutionStarted {
                initiated_event_id,
                child_run_id,
                ..
            } => answers.push((initiated_event_id, Some(child_run_id))),
            HistoryEventKind::StartChildWorkflowExecutionFailed {
                initiated_event_id,
                cause,
                ..
            } => {
                assert_eq!(cause, "WORKFLOW_ALREADY_EXISTS");
                answers.push((initiated_event_id, None));
            }
            _ => {}
        }
    }
    let started = after.children.get(&second_id).and_then(|c| c.child_run_id);
    assert_eq!(started.is_some(), allowed);
    assert_eq!(
        answers,
        [(first_id, Some(incumbent.run_id)), (second_id, started)]
    );
    if let Some(run) = started {
        let child = &after.children[&second_id];
        let current = f
            .repo
            .find_latest_run(child.namespace_id, &child.child_workflow_id)
            .await
            .unwrap()
            .unwrap();
        let created = state(&f.repo, current).await;
        assert_eq!(created.run_id, run);
        assert_eq!(created.parent_initiated_event_id, second_id);
        assert_eq!(created.started_at, now);
        assert_ne!(run, incumbent.run_id);
    }
    if replace {
        let history = f.repo.read_history(first, 0, 64).await.unwrap();
        assert_terminate(&history, started.unwrap());
        assert_eq!(history.last().unwrap().happened_at, now);
    } else {
        assert_eq!(state(&f.repo, first).await, before);
    }
}

async fn external_case(
    seed: u64,
    pinned: u8,
    parent: u8,
    signal_only: bool,
    cancel_only: bool,
    close_before_retry: bool,
) {
    let mut f = Fixture::new(seed).await;
    let old = f.target.clone();
    applied(
        f.lane
            .submit(old.run_key, Command::Start(old.clone()))
            .await
            .unwrap(),
    );
    terminal(&f, old.run_key).await;
    let closed = state(&f.repo, old.run_key).await;
    f.target.run_id = RunId::new();
    f.target.run_key = RunKey::derive(
        f.target.namespace_id,
        &f.target.workflow_id,
        f.target.run_id,
    );
    f.target.original_execution_run_id = Some(f.target.run_id);
    f.target.request.request_id.0.push_str("-new");
    if parent != 0 {
        f.target.parent_run_id = Some(if parent == 2 {
            RunId::new()
        } else {
            f.source.run_id
        });
        f.target.parent_workflow_id = Some(if parent == 3 {
            WorkflowId("another".into())
        } else {
            f.source.workflow_id.clone()
        });
        f.target.parent_namespace_id = Some(f.source.namespace_id);
        f.target.parent_run_key = Some(RunKey::derive(
            f.source.namespace_id,
            f.target.parent_workflow_id.as_ref().unwrap(),
            f.target.parent_run_id.unwrap(),
        ));
        f.target.parent_initiated_event_id = 99;
    }
    let target = f.target.run_key;
    applied(
        f.lane
            .submit(target, Command::Start(f.target.clone()))
            .await
            .unwrap(),
    );
    let target_run_id = [None, Some(old.run_id), Some(f.target.run_id)][pinned as usize];
    let reason = if seed.is_multiple_of(2) {
        ""
    } else {
        "stop ✓"
    };
    let source = f
        .complete(
            &f.source,
            vec![
                WorkflowCommand::SignalExternalWorkflowExecution {
                    child_workflow_only: signal_only,
                    target_namespace_id: f.target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: f.target.workflow_id.clone(),
                    target_run_id,
                    signal_name: "poke".into(),
                    input: Payloads::default(),
                    header: None,
                    control: "s".into(),
                },
                WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: reason.into(),
                    child_workflow_only: cancel_only,
                    target_namespace_id: f.target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: f.target.workflow_id.clone(),
                    target_run_id,
                    control: "c".into(),
                },
            ],
        )
        .await;
    let mut operations = tokeira_storage::derive_operations(&source, ShardId(0)).unwrap();
    operations.sort_by_key(|r| r.incarnation.key.initiating_event);
    let signal = operations.remove(0);
    let cancel = operations.remove(0);
    let sid = signal.incarnation.key.initiating_event;
    let cid = cancel.incarnation.key.initiating_event;
    let signalled = pinned != 1 && (!signal_only || parent == 1);
    let retry = close_before_retry && signalled;
    if retry {
        f.repo.fail_outbound_before.store(32, Ordering::SeqCst);
        assert!(drive(&f, signal.clone()).await.is_err());
        terminal(&f, target).await;
    }
    drive(&f, signal).await.unwrap();
    drive(&f, cancel).await.unwrap();
    let current = state(&f.repo, target).await;
    assert_eq!(current.signal_count, u64::from(signalled));
    let closed_target = pinned == 1 || retry;
    let cancelled = !closed_target && (!cancel_only || parent == 1);
    assert_eq!(current.cancel_requested, cancelled);
    let causes: Vec<_> = f
        .repo
        .read_history(target, 0, 64)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.kind {
            HistoryEventKind::WorkflowExecutionCancelRequested {
                reason,
                external_initiated_event_id,
                ..
            } => Some((reason, external_initiated_event_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        causes,
        cancelled
            .then_some((reason.to_owned(), cid))
            .into_iter()
            .collect::<Vec<_>>()
    );
    let after_old = state(&f.repo, old.run_key).await;
    assert_eq!(after_old.last_event_id, closed.last_event_id);
    assert!(!after_old.cancel_requested);
    let outcomes: Vec<_> = f
        .repo
        .read_history(f.source.run_key, source.last_event_id, 64)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.kind {
            HistoryEventKind::ExternalWorkflowExecutionSignaledV2 {
                initiated_event_id, ..
            }
            | HistoryEventKind::ExternalWorkflowExecutionCancelRequested {
                initiated_event_id,
                ..
            } => Some((initiated_event_id, true)),
            HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 {
                initiated_event_id,
                cause,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 {
                initiated_event_id,
                cause,
                ..
            } => {
                assert_eq!(cause, "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND");
                Some((initiated_event_id, false))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        outcomes,
        [(sid, signalled), (cid, cancelled || closed_target)]
    );
}

#[tokio::test(start_paused = true)]
async fn unpinned_cancel_rediscovers_a_successor_before_commit() {
    Box::pin(async {
        let f = Fixture::new(715).await;
        applied(
            f.lane
                .submit(f.target.run_key, Command::Start(f.target.clone()))
                .await
                .unwrap(),
        );
        terminal(&f, f.target.run_key).await;
        let parent = f
            .complete(
                &f.source,
                vec![WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: String::new(),
                    child_workflow_only: false,
                    target_namespace_id: f.target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: f.target.workflow_id.clone(),
                    target_run_id: None,
                    control: String::new(),
                }],
            )
            .await;
        let cancel = tokeira_storage::derive_operations(&parent, ShardId(0))
            .unwrap()
            .remove(0);
        let mut successor = f.target.clone();
        successor.run_id = RunId::new();
        successor.original_execution_run_id = Some(successor.run_id);
        successor.run_key = RunKey::derive(
            successor.namespace_id,
            &successor.workflow_id,
            successor.run_id,
        );
        successor.request.request_id.0.push_str("-successor");
        *f.repo.transition_before_destination.lock().unwrap() = Some(
            BasicKernel
                .apply(LoadedRun::Absent, Command::Start(successor.clone()))
                .unwrap(),
        );
        let err = drive(&f, cancel.clone()).await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<tokeira_storage::RecoveryError>(),
            Some(tokeira_storage::RecoveryError::Obsolete)
        ));
        assert_eq!(state(&f.repo, f.source.run_key).await, parent);
        drive(&f, cancel).await.unwrap();
        assert!(state(&f.repo, successor.run_key).await.cancel_requested);
    })
    .await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 5
    // Repeated close delivery respects the actual chain, and reset never uses the Describe copy.
    #[test]
    fn close_redelivery_and_reset_ignore_describe_rows(
        seed in any::<u64>(), first in 0usize..3, second in 0usize..3, reverse in any::<bool>()
    ) {
        executor().block_on(Box::pin(close_copy_case(seed,first,second,reverse)));
    }
}

async fn close_copy_case(seed: u64, first: usize, second: usize, reverse: bool) {
    let mut f = Fixture::new(seed).await;
    let policy = [
        ParentClosePolicy::Abandon,
        ParentClosePolicy::RequestCancel,
        ParentClosePolicy::Terminate,
    ];
    let mut commands = vec![f.child_command(vec![1]), f.child_command(vec![2])];
    for (cmd, index) in commands.iter_mut().zip([first, second]) {
        if let WorkflowCommand::StartChildWorkflow {
            parent_close_policy,
            ..
        } = cmd
        {
            *parent_close_policy = policy[index];
        }
    }
    let parent = f.complete(&f.source, commands).await;
    let starts = tokeira_storage::derive_operations(&parent, ShardId(0)).unwrap();
    drive(&f, starts[0].clone()).await.unwrap();
    let child = chosen(&f, &starts[0]).await;
    let open = f.complete(&f.source, Vec::new()).await;
    let fork = open.last_event_id;
    let mut close = BasicKernel
        .apply(
            LoadedRun::Existing(open.clone()),
            Command::Terminate(tokeira_kernel::TerminateRequest {
                first_execution_run_id: None,
                reason: "close".into(),
                details: None,
                identity: "test".into(),
                links: vec![],
                request: RequestContext::unattributed(f.source.now),
                now: f.source.now,
            }),
        )
        .unwrap();
    let copy = close
        .next_state
        .closed_children_for_describe
        .clone()
        .unwrap();
    assert_eq!(copy.len(), 2);
    assert_eq!(copy[0].parent_close_policy, policy[first]);
    assert!(copy[0].run_id.is_some());
    assert!(copy[1].run_id.is_none());
    let snapshot = f.repo.snapshot().await.unwrap();
    applied(
        f.repo
            .commit_transition(open.run_key, close.clone(), WriteFence::Unfenced)
            .await
            .unwrap(),
    );
    let mut intents = f
        .repo
        .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
        .await
        .unwrap()
        .rows;
    if reverse {
        intents.reverse();
    }
    for intent in intents {
        for _ in 0..2 {
            f.publisher()
                .drive_outbound_intent(
                    intent,
                    Attempt::capture(&f.owner, ShardId(0)).unwrap(),
                    &f.owner,
                )
                .await
                .unwrap();
        }
    }
    let restored = InMemoryStore::from_snapshot(&f.repo.snapshot().await.unwrap()).unwrap();
    assert_eq!(
        state(&restored, open.run_key)
            .await
            .closed_children_for_describe
            .as_ref(),
        Some(&copy)
    );
    let actual = state(&restored, child).await;
    assert_eq!(actual.is_open(), first != 2);
    assert_eq!(actual.cancel_requested, first == 1);
    assert!(
        restored
            .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
            .await
            .unwrap()
            .rows
            .iter()
            .all(|row| row.key.source_run != open.run_key)
    );
    for projection in [Some(copy), None, Some(Vec::new())] {
        f.repo = Arc::new(Repository {
            inner: InMemoryStore::from_snapshot(&snapshot).unwrap(),
            ..Default::default()
        });
        f.repo.hold_discovery.store(true, Ordering::SeqCst);
        tokeira_storage::prepare_execution_placement(&f.repo.inner)
            .await
            .unwrap();
        close.next_state.closed_children_for_describe = projection.clone();
        applied(
            f.repo
                .commit_transition(open.run_key, close.clone(), WriteFence::Unfenced)
                .await
                .unwrap(),
        );
        let runtime = TokeiraRuntime::new_with_config(f.repo.clone(), RuntimeConfig::default());
        let successor = reset_at(&f, &runtime, &f.source, fork).await;
        let reset = state(&f.repo, successor.run_key).await;
        assert_eq!(reset.children, open.children);
        assert!(reset.closed_children_for_describe.is_none());
        assert_eq!(
            state(&f.repo, open.run_key)
                .await
                .closed_children_for_describe,
            projection
        );
    }
}
