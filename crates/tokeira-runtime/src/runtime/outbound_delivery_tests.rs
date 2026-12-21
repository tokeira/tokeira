//! Local/peer destination parity through persisted recipes and both lease fences.

use super::*;
use crate::runtime::*;
use proptest::prelude::*;
use tokeira_kernel::{
    BasicKernel, Command, HistoryEvent, HistoryEventKind, Kernel, LoadedRun, OperationKind,
    PendingExternalCancel, PendingExternalSignal,
};
use tokeira_storage::{DeliveryGuard, ExecutionHomeFence, InMemoryStore, LeaseRepository};
use tokeira_types::{Payload, Payloads, RunKey, ShardEpoch, ShardId, WorkflowId};

fn home(start: &tokeira_kernel::StartRequest) -> ShardId {
    tokeira_types::execution_home_bundle(
        start.namespace_id.0.as_bytes(),
        start.workflow_id.0.as_bytes(),
        8,
    )
}

fn receiver(repo: Arc<InMemoryStore>, home: ShardId) -> TokeiraRuntime<InMemoryStore> {
    let runtime = TokeiraRuntime::new_with_nexus_and_shards(
        repo,
        2,
        LaneConfig {
            controller_managed_placement: true,
            ..Default::default()
        },
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        8,
        "destination".into(),
        false,
    );
    {
        let mut owner = runtime.shard_owner.write().unwrap();
        owner.record_acquired(home, ShardEpoch(1));
        owner.mark_active(home);
    }
    runtime
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-child-workflow-ids, Property 5
    // Both routes require the exact parent and read the reason from the same initiation.
    // Feature: outbound-dispatch-recovery, Property 18: Remote delivery grants no extra authority.
    #[test]
    fn peer_and_local_hydration_agree_under_owner_and_reference_changes(
        child_only in any::<bool>(),
        parent in prop_oneof![Just(Parent::Missing), Just(Parent::Source), Just(Parent::OtherRun)],
        reason in prop_oneof![Just(String::new()), "cancel [a-z]{1,8} ✓"],
        bytes in proptest::collection::vec(any::<u8>(), 0..128),
        mutation in prop_oneof![3 => Just(0u8), 1 => 2u8..5],
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap()
            .block_on(deliver_both(child_only, parent, reason, bytes, mutation))?;
    }
}

#[tokio::test(start_paused = true)]
async fn matching_parent_can_signal_and_cancel_over_a_peer() {
    deliver_both(true, Parent::Source, "invoice paid ✓".into(), vec![7], 0)
        .await
        .unwrap();
}

// A workflow ID alone cannot authorize either child-only command on the peer.
#[tokio::test(start_paused = true)]
async fn peer_refuses_signal_and_cancel_from_another_run_of_the_parent() {
    deliver_both(true, Parent::OtherRun, "invoice paid ✓".into(), vec![7], 0)
        .await
        .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Parent {
    Missing,
    Source,
    OtherRun,
}

async fn deliver_both(
    child_only: bool,
    parent: Parent,
    reason: String,
    bytes: Vec<u8>,
    mutation: u8,
) -> std::result::Result<(), TestCaseError> {
    let initial = InMemoryStore::with_shard_count(8);
    let repo = InMemoryStore::from_snapshot(&initial.snapshot().await.unwrap()).unwrap();
    let mut source = super::super::tests::sample_start_request(None, None);
    source.workflow_id = WorkflowId("source".into());
    source.run_key = RunKey::derive(source.namespace_id, &source.workflow_id, source.run_id);
    let source_home = home(&source);
    let mut target = source.clone();
    target.run_id = tokeira_types::RunId::new();
    for i in 0..1000 {
        target.workflow_id = WorkflowId(format!("destination-{i}"));
        if home(&target) != source_home {
            break;
        }
    }
    let destination_home = home(&target);
    assert_ne!(source_home, destination_home);
    target.run_key = RunKey::derive(target.namespace_id, &target.workflow_id, target.run_id);
    target.request.request_id = tokeira_types::RequestId("target-start".into());
    if parent != Parent::Missing {
        let run = if parent == Parent::Source {
            source.run_id
        } else {
            let other = tokeira_types::RunId::new();
            assert_ne!(other, source.run_id);
            other
        };
        target.parent_namespace_id = Some(source.namespace_id);
        target.parent_workflow_id = Some(source.workflow_id.clone());
        target.parent_run_id = Some(run);
        target.parent_run_key = Some(RunKey::derive(
            source.namespace_id,
            &source.workflow_id,
            run,
        ));
        target.parent_initiated_event_id = 42;
    }
    let payload = Payloads(vec![Payload::new(bytes)]);
    let mut transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(source.clone()))
        .unwrap();
    let initiation = transition.next_state.last_event_id + 1;
    transition.history_events.push(HistoryEvent {
        event_group_markers: Vec::new(),
        user_metadata: None,
        event_id: initiation,
        happened_at: source.now,
        kind: if child_only {
            HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
                workflow_task_completed_event_id: 0,
                namespace_id: target.namespace_id,
                namespace: None,
                target_workflow_id: target.workflow_id.clone(),
                target_run_id: Some(target.run_id),
                signal_name: "signal".into(),
                input: payload.clone(),
                header: None,
                control: "control".into(),
            }
        } else {
            HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: 0,
                namespace_id: target.namespace_id,
                namespace: None,
                target_workflow_id: target.workflow_id.clone(),
                target_run_id: Some(target.run_id),
                signal_name: "signal".into(),
                input: payload.clone(),
                header: None,
                control: "control".into(),
            }
        },
    });
    transition.event_principals.push(None);
    transition.next_state.last_event_id = initiation;
    transition.next_state.pending_external_signals.insert(
        initiation,
        PendingExternalSignal {
            initiated_event_id: initiation,
            target_namespace_id: target.namespace_id,
            target_namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: Some(target.run_id),
            signal_name: "signal".into(),
        },
    );
    let cancel_id = initiation + 1;
    let cancel = if !reason.is_empty() {
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            workflow_task_completed_event_id: 0,
            namespace_id: target.namespace_id,
            namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: Some(target.run_id),
            control: "control".into(),
            child_workflow_only: child_only,
            reason: reason.clone(),
        }
    } else if child_only {
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id: 0,
            namespace_id: target.namespace_id,
            namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: Some(target.run_id),
            control: "control".into(),
        }
    } else {
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id: 0,
            namespace_id: target.namespace_id,
            namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: Some(target.run_id),
            control: "control".into(),
        }
    };
    transition.history_events.push(HistoryEvent {
        event_group_markers: Vec::new(),
        user_metadata: None,
        event_id: cancel_id,
        happened_at: source.now,
        kind: cancel,
    });
    transition.event_principals.push(None);
    transition.next_state.last_event_id = cancel_id;
    transition.next_state.pending_external_cancels.insert(
        cancel_id,
        PendingExternalCancel {
            initiated_event_id: cancel_id,
            target_namespace_id: target.namespace_id,
            target_namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: Some(target.run_id),
        },
    );
    let state = transition.next_state.clone();
    repo.commit_transition(source.run_key, transition, WriteFence::Unfenced)
        .await
        .unwrap();
    repo.commit_transition(
        target.run_key,
        BasicKernel
            .apply(LoadedRun::Absent, Command::Start(target.clone()))
            .unwrap(),
        WriteFence::Unfenced,
    )
    .await
    .unwrap();
    tokeira_storage::prepare_execution_placement(&repo)
        .await
        .unwrap();
    repo.try_acquire_bundle(source_home, "source".into(), "source:1".into())
        .await
        .unwrap();
    repo.try_acquire_bundle(
        destination_home,
        "destination".into(),
        "destination:1".into(),
    )
    .await
    .unwrap();
    let rows = tokeira_storage::derive_operations(&state, source_home).unwrap();
    let mut claimed_home = destination_home;
    match mutation {
        2 => claimed_home = source_home,
        3 | 4 => {
            let (home, owner) = if mutation == 3 {
                (source_home, "source")
            } else {
                (destination_home, "destination")
            };
            repo.relinquish_bundle(home, owner.into(), ShardEpoch(1))
                .await
                .unwrap();
            repo.try_acquire_bundle(home, "replacement".into(), "replacement:1".into())
                .await
                .unwrap();
        }
        _ => {}
    }
    let snapshot = repo.snapshot().await.unwrap();
    let local_store = Arc::new(InMemoryStore::from_snapshot(&snapshot).unwrap());
    let remote_store = Arc::new(InMemoryStore::from_snapshot(&snapshot).unwrap());
    tokeira_storage::prepare_execution_placement(local_store.as_ref())
        .await
        .unwrap();
    tokeira_storage::prepare_execution_placement(remote_store.as_ref())
        .await
        .unwrap();
    let local = receiver(local_store.clone(), destination_home);
    let remote = receiver(remote_store.clone(), destination_home);
    let accepted = mutation == 0 && (!child_only || parent == Parent::Source);
    // Both submissions carry the same acquisition. The first refusal can
    // revoke it, so the second must still be fenced with that generation.
    let attempt = Attempt::capture(&local.shard_owner, destination_home).unwrap();
    for kind in [OperationKind::ExternalSignal, OperationKind::ExternalCancel] {
        let row = rows
            .iter()
            .find(|row| row.incarnation.key.kind == kind)
            .unwrap();
        let reference = OutboundDeliveryReference {
            authority: DeliveryGuard::Operation {
                incarnation: row.incarnation,
            },
            source_fence: WriteFence::Lease(ExecutionHomeFence {
                home: source_home,
                owner: "source".into(),
                epoch: ShardEpoch(1),
            }),
            phase: DeliveryPhase::External,
            destination: target.run_key,
            destination_home: claimed_home,
        };
        let local_result = local
            .outbound_publisher
            .receive_outbound(&reference, attempt.clone(), &local.shard_owner)
            .await;
        let remote_result = remote.deliver_outbound_reference(reference.clone()).await;
        prop_assert_eq!(
            matches!(remote_result, OutboundDeliveryOutcome::Applied { .. }),
            accepted
        );
        prop_assert_eq!(
            matches!(local_result, Ok(CommitResult::Applied { .. })),
            accepted
        );
        if mutation == 0 && !accepted {
            assert!(matches!(
                remote_result,
                OutboundDeliveryOutcome::Terminal(crate::OutboundTerminalCause::MissingExecution)
            ));
        }
        if accepted {
            remote.deliver_outbound_reference(reference).await;
        }
    }
    for store in [&local_store, &remote_store] {
        let LoadedRun::Existing(target_state) = store.load_run(target.run_key).await.unwrap()
        else {
            panic!("target missing");
        };
        prop_assert_eq!(target_state.signal_count, u64::from(accepted));
        prop_assert_eq!(target_state.cancel_requested, accepted);
        prop_assert_eq!(
            store.load_run(source.run_key).await.unwrap(),
            LoadedRun::Existing(state.clone())
        );
        let history = store.read_history(target.run_key, 0, 100).await.unwrap();
        let signals: Vec<_> = history
            .iter()
            .filter_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionSignaled { input, .. } => Some(input),
                _ => None,
            })
            .collect();
        prop_assert_eq!(
            signals,
            accepted.then_some(&payload).into_iter().collect::<Vec<_>>()
        );
        let cancels: Vec<_> = history
            .iter()
            .filter_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionCancelRequested {
                    reason,
                    external_initiated_event_id,
                    ..
                } => Some((reason, *external_initiated_event_id)),
                _ => None,
            })
            .collect();
        prop_assert_eq!(
            cancels,
            accepted
                .then_some((&reason, cancel_id))
                .into_iter()
                .collect::<Vec<_>>()
        );
    }
    for runtime in [local, remote] {
        let shutdown = runtime.shutdown_handle();
        shutdown.begin_shutdown();
        drop(runtime);
        shutdown
            .wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }
    Ok(())
}
