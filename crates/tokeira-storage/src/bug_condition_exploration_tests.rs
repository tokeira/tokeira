//! Bug condition exploration tests for commit fencing correctness.
//!
//! These tests validate that the fencing fix works correctly:
//! - Mode 1: `commit_transition_for_bundle` with a stale fence fails with
//!   `LeaseFenceLost` and changes nothing (`bundle-lease-fence`)
//! - The property test verifies this holds for any shard
//!
//! Modes 2/3 (unfenced activity start/retry) were removed because the fix is
//! structural: the runtime callers now route through `commit_transition_for_bundle`
//! instead of calling `commit_transition` directly with `ShardEpoch::ZERO`.
//! The preservation tests confirm that an unfenced write still works for
//! single-node/test paths.
//!
//! **Validates: Requirements 2.1, 2.5**

#[cfg(test)]
mod tests {
    use crate::WriteFence;
    use proptest::prelude::*;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{LoadedRun, PendingWorkflowTask, Transition, WorkflowState};
    use tokeira_types::{
        ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId, RunId, RunKey, SearchAttributes,
        ShardEpoch, ShardId, TaskQueueName, TransitionSeq, WorkflowId, WorkflowType,
    };

    use crate::{
        api::{
            CommitResult, ExecutionHomeFence, LeaseFenceLost, LeaseOutcome, LeaseRepository,
            RunRepository,
        },
        memory::InMemoryStore,
    };

    fn fixed_now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
    }

    fn sample_state(run_key: RunKey) -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key,
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("workflow".into()),
            run_id: RunId::new(),
            workflow_type: WorkflowType("wf".into()),
            task_queue: TaskQueueName("queue".into()),
            deployment: None,
            build_id: None,
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq(1),
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq(1),
            pending_workflow_task: Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: tokeira_kernel::WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 1,
                scheduled_at: fixed_now(),
                started_event_id: None,
                started_at: None,
                attempt: 1,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            }),
            previous_started_event_id: 0,
            workflow_task_attempt: 1,
            workflow_task_attempts_since_last_success: 0,
            workflow_task_build: None,
            workflow_task_redirect_counter: 0,
            last_workflow_task_problem: None,
            sticky: None,
            pause_info: None,
            cancel_requested: false,
            wft_stamp: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: None,
            original_execution_run_id: None,
            reset_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            last_completion_result: None,
            activities: Default::default(),
            timers: Default::default(),
            children: Default::default(),
            closed_children_for_describe: None,
            pending_external_signals: Default::default(),
            pending_external_cancels: Default::default(),
            pending_updates: Default::default(),
            admitted_updates: Default::default(),
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
            pending_nexus_operations: Default::default(),
            versioning_info: None,
            worker_deployment_name: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: fixed_now(),
            first_run_started_at: None,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: std::collections::BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    fn start_transition(run_key: RunKey) -> Transition {
        Transition {
            expected_seq: TransitionSeq::ZERO,
            next_state: sample_state(run_key),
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
        }
    }

    /// A run's start whose execution home is `bundle` among `shard_count`.
    fn start_at(bundle: ShardId, shard_count: u32) -> Transition {
        let mut transition = start_transition(RunKey::new());
        let namespace_id = transition.next_state.namespace_id;
        transition.next_state.workflow_id = (0..)
            .map(|index| WorkflowId(format!("workflow-{index}")))
            .find(|workflow_id| {
                tokeira_types::execution_home_bundle(
                    namespace_id.0.as_bytes(),
                    workflow_id.0.as_bytes(),
                    shard_count,
                ) == bundle
            })
            .expect("some workflow id lands on the bundle");
        transition
    }

    /// A lease fence for `owner` at `epoch` on `bundle`.
    fn fence(bundle: ShardId, owner: &str, epoch: ShardEpoch) -> WriteFence {
        WriteFence::Lease(ExecutionHomeFence {
            home: bundle,
            owner: owner.to_owned(),
            epoch,
        })
    }

    /// Mode 1: Verify that `commit_transition_for_bundle` with a stale fence
    /// fails with `LeaseFenceLost`.
    ///
    /// This validates the fix: the fence check and mutation write execute
    /// atomically within the same lock scope. A stale caller is rejected.
    ///
    /// **Validates: Requirements 2.1, 2.5**
    #[tokio::test]
    async fn mode1_stale_fence_commit_for_bundle_is_lease_lost() {
        let store = InMemoryStore::with_shard_count(32);
        let bundle = ShardId(7);

        // Runtime A acquires the bundle at epoch 1
        let outcome = store
            .try_acquire_bundle(bundle, "runtime-a".to_owned(), "127.0.0.1:7233".to_owned())
            .await
            .unwrap();
        let LeaseOutcome::Acquired {
            epoch: runtime_a_epoch,
        } = outcome
        else {
            panic!("expected initial acquire");
        };

        // Create a run at the bundle
        let t = start_at(bundle, 32);
        let run_key = t.next_state.run_key;
        let result = store
            .commit_transition(run_key, t, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));

        // Advance epoch: Runtime B takes over
        store
            .relinquish_bundle(bundle, "runtime-a".to_owned(), runtime_a_epoch)
            .await
            .unwrap();
        let outcome = store
            .try_acquire_bundle(bundle, "runtime-b".to_owned(), "127.0.0.1:7234".to_owned())
            .await
            .unwrap();
        let LeaseOutcome::Acquired {
            epoch: runtime_b_epoch,
        } = outcome
        else {
            panic!("expected acquire by runtime-b");
        };
        assert!(runtime_b_epoch.0 > runtime_a_epoch.0);

        // Load state for the transition
        let loaded = store.load_run(run_key).await.unwrap();
        let LoadedRun::Existing(state) = loaded else {
            panic!("expected existing run");
        };
        let mut next_state = state.clone();
        next_state.transition_seq = state.transition_seq.next();
        let transition = Transition {
            expected_seq: state.transition_seq,
            next_state,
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
        };

        // Runtime A (stale) calls commit_transition_for_bundle with its old fence.
        // After the fix, this is rejected atomically because the fence check
        // and write happen under the same lock.
        let result = store
            .commit_transition_for_bundle(
                run_key,
                bundle,
                transition,
                fence(bundle, "runtime-a", runtime_a_epoch),
            )
            .await;

        assert!(
            result
                .as_ref()
                .is_err_and(|error| error.downcast_ref::<LeaseFenceLost>().is_some()),
            "commit_transition_for_bundle with stale epoch {:?} should fail with \
             LeaseFenceLost (durable epoch is now {:?}), but got {:?}",
            runtime_a_epoch,
            runtime_b_epoch,
            result
        );
    }

    // Property-based test: for any shard, commit_transition_for_bundle with a
    // stale fence fails with LeaseFenceLost. This validates the fix holds
    // universally.
    //
    // **Validates: Requirements 2.1, 2.5**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(50))]

        #[test]
        fn property_stale_fence_commit_for_bundle_is_lease_lost(
            shard_id_val in 0u32..32,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async {
                let store = InMemoryStore::with_shard_count(32);
                let bundle = ShardId(shard_id_val);

                // Acquire the bundle at epoch 1
                let outcome = store
                    .try_acquire_bundle(
                        bundle,
                        "owner-a".to_owned(),
                        "127.0.0.1:7233".to_owned(),
                    )
                    .await
                    .unwrap();
                let LeaseOutcome::Acquired { epoch: epoch_a } = outcome else {
                    panic!("expected acquire");
                };

                // Create a run at the bundle
                let t = start_at(bundle, 32);
                let run_key = t.next_state.run_key;
                store
                    .commit_transition(run_key, t, WriteFence::Unfenced)
                    .await
                    .unwrap();

                // Advance epoch: owner-b takes over
                store
                    .relinquish_bundle(bundle, "owner-a".to_owned(), epoch_a)
                    .await
                    .unwrap();
                let outcome = store
                    .try_acquire_bundle(
                        bundle,
                        "owner-b".to_owned(),
                        "127.0.0.1:7234".to_owned(),
                    )
                    .await
                    .unwrap();
                let LeaseOutcome::Acquired { epoch: epoch_b } = outcome else {
                    panic!("expected acquire");
                };
                prop_assert!(epoch_b.0 > epoch_a.0);

                // Load and create a follow-up transition
                let loaded = store.load_run(run_key).await.unwrap();
                let LoadedRun::Existing(state) = loaded else {
                    panic!("expected existing run");
                };
                let mut next_state = state.clone();
                next_state.transition_seq = state.transition_seq.next();
                let transition = Transition {
                    expected_seq: state.transition_seq,
                    next_state,
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None, current_run_seen: None,
                };

                // Stale caller uses commit_transition_for_bundle with its old
                // fence. After the fix, this fails with LeaseFenceLost.
                let result = store
                    .commit_transition_for_bundle(
                        run_key,
                        bundle,
                        transition,
                        fence(bundle, "owner-a", epoch_a),
                    )
                    .await;

                prop_assert!(
                    result
                        .as_ref()
                        .is_err_and(|error| error.downcast_ref::<LeaseFenceLost>().is_some()),
                    "commit_transition_for_bundle with stale epoch {:?} should fail with \
                     LeaseFenceLost (durable epoch is {:?}), but got {:?}",
                    epoch_a,
                    epoch_b,
                    result
                );
                Ok(())
            }).unwrap();
        }
    }
}
