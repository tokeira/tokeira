//! Completion-owned task contracts through real persistence and timeout recovery.

use super::{discovery_tests::stop, *};
use crate::{RegisterPolledDeployment, SetCurrent};
use tokeira_kernel::{
    CompletionWorkflowTaskStart, StickySpec, UpdateProtocolBody, WorkflowCommand, WorkflowTaskType,
};
use tokeira_storage::{
    BuildId as StoredBuildId, DeploymentName, DeploymentTaskQueueType, InMemoryStore,
    WorkflowDiscoveryRange, WorkflowDispatchRouting,
};
use tokeira_types::TaskQueueName;

pub(super) async fn fixture() -> (
    Arc<InMemoryStore>,
    TokeiraRuntime<InMemoryStore>,
    StartedWorkflowTask,
    QueueKey,
) {
    fixture_with_start(tests::sample_start_request(None, None)).await
}

pub(super) async fn fixture_with_start(
    request: StartRequest,
) -> (
    Arc<InMemoryStore>,
    TokeiraRuntime<InMemoryStore>,
    StartedWorkflowTask,
    QueueKey,
) {
    let store = Arc::new(InMemoryStore::default());
    let runtime = TokeiraRuntime::new(
        store.clone(),
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("a".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    (store, runtime, first, queue)
}

pub(super) fn completion(
    task: &StartedWorkflowTask,
    return_new: bool,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        token: task.token.clone(),
        client_discards_speculative_with_events: false,
        identity: task.worker_identity.clone(),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands: Vec::new(),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        eager_activities: Default::default(),
        inline_workflow_task: return_new.then_some(CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        }),
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(OffsetDateTime::now_utc()),
        now: OffsetDateTime::now_utc(),
    }
}

pub(super) async fn admit(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: &StartedWorkflowTask,
    id: &str,
) {
    runtime
        .update_workflow(
            ExecutionRef {
                namespace_id: task.origin.namespace_id,
                workflow_id: task.workflow_id.clone(),
                run_id: Some(task.run_id),
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                id.to_string(),
                "handler".to_string(),
                Payloads::default(),
            ),
            RequestContext {
                request_id: RequestId(format!("admit-{id}")),
                ..RequestContext::unattributed(OffsetDateTime::now_utc())
            },
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await
        .unwrap();
}

async fn no_delivery(
    store: &InMemoryStore,
    runtime: &TokeiraRuntime<InMemoryStore>,
    queue: &QueueKey,
    task: &StartedWorkflowTask,
) {
    let page = store
        .list_workflow_dispatch_page(
            &WorkflowDiscoveryRange {
                namespace_id: queue.namespace_id,
                queue_name: queue.task_queue.clone(),
                routing: WorkflowDispatchRouting::Live,
            },
            None,
            std::num::NonZeroU32::new(100).unwrap(),
        )
        .await
        .unwrap();
    assert!(page.candidates.is_empty());
    assert!(
        store
            .list_sticky_workflow_dispatch(
                ShardId(0),
                None,
                std::num::NonZeroU32::new(100).unwrap()
            )
            .await
            .unwrap()
            .candidates
            .is_empty()
    );
    assert!(
        runtime
            .broker
            .try_claim_workflow_task(queue, task.run_key)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn update_only_inline_is_virtual_and_rejection_discards_it() {
    let (store, runtime, first, queue) = fixture().await;
    admit(&runtime, &first, "new").await;
    let outcome = runtime
        .complete_workflow_task_with_result(completion(&first, true))
        .await
        .unwrap();
    let inline = outcome.workflow_task.unwrap();
    let CommitResult::Applied { new_state } = outcome.commit else {
        panic!("commit");
    };
    assert_eq!(
        new_state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Speculative
    );
    assert_eq!(inline.token.started_event_id, new_state.last_event_id + 2);
    assert_eq!(
        inline.previous_started_event_id,
        first.token.started_event_id
    );
    assert!(inline.is_sticky_match);
    no_delivery(&store, &runtime, &queue, &inline).await;
    assert_eq!(
        runtime
            .pending_update_transports(inline.run_key, false)
            .len(),
        1
    );
    let mut reject = completion(&inline, true);
    reject.commands.push(WorkflowCommand::ProtocolMessage {
        message_id: "reject".into(),
        body: UpdateProtocolBody::Rejected {
            update_id: "new".into(),
            failure: tokeira_types::Payload::new(Vec::new()),
            has_request: true,
        },
    });
    let dropped = runtime
        .complete_workflow_task_with_result(reject)
        .await
        .unwrap();
    assert!(dropped.workflow_task.is_none());
    let CommitResult::Applied {
        new_state: dropped_state,
    } = dropped.commit
    else {
        panic!("commit");
    };
    assert_eq!(dropped_state.last_event_id, new_state.last_event_id);
    assert_eq!(
        dropped_state.previous_started_event_id,
        first.token.started_event_id
    );
    assert!(dropped_state.pending_workflow_task.is_none());
    stop(&runtime).await;
}

// A completion on a run without an assignment records whatever stamp the
// worker reports, so the run's next task goes to that stamp's build. Once a
// task has completed, Temporal refuses a start there without redirect info,
// and matching drops the task. The run keeps no assignment and no new
// history (service/history/api/respondworkflowtaskcompleted/api.go:231-243,
// common/worker_versioning/worker_versioning.go:286-288,
// service/history/workflow/mutable_state_impl.go:3658-3669 and
// service/matching/matching_engine.go:809-819 @ v1.32.0).
#[tokio::test]
async fn legacy_build_start_after_a_completion_is_refused_without_assigning() {
    let (store, runtime, first, mut queue) = fixture().await;
    let build = BuildId("b".into());
    let mut reply = completion(&first, false);
    reply.worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(tokeira_kernel::WorkerVersionStamp::versioned(&build)),
    });
    runtime.complete_workflow_task(reply).await.unwrap();
    admit(&runtime, &first, "new").await;
    let history = store.history_snapshot().await;
    let LoadedRun::Existing(before) = store.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    assert!(before.assigned_build_id().is_none());
    let pending = before.pending_workflow_task.clone().unwrap();
    assert_eq!(pending.task_type, WorkflowTaskType::Speculative);

    let error = runtime
        .submit_for_owned_shard(
            first.run_key,
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: Some(tokeira_kernel::WorkerVersionStamp::versioned(&build)),
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-on-b".into(),
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                polled_task_queue: queue.task_queue.clone(),
                now: first.started_time,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            }),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(
            tokeira_kernel::Reject::ObsoleteDispatchBuildId
        ))
    ));

    // The poll takes the offer from b, drops it when the start is refused and
    // answers empty, as matching does.
    let offer = (first.run_key, pending.logical_seq);
    assert!(runtime.broker.knows_offer(offer).await);
    queue.build_id = Some(build);
    let polled = runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("worker".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
    assert!(polled.is_none());
    assert!(!runtime.broker.knows_offer(offer).await);
    let LoadedRun::Existing(after) = store.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    assert!(after.assigned_build_id().is_none());
    assert_eq!(after.pending_workflow_task, before.pending_workflow_task);
    assert_eq!(after.transition_seq, before.transition_seq);
    assert_eq!(store.history_snapshot().await, history);
    stop(&runtime).await;
}

// A refused start commits nothing, so the task's dispatch row stays and every
// discovery pass reads it again. The refused poll's record keeps discovery
// from offering the task to the same queue, as matching drops it once
// (service/matching/matching_engine.go:809-819 @ v1.32.0).
#[tokio::test]
async fn discovery_does_not_readmit_a_task_whose_start_was_refused() {
    let (store, runtime, first, mut queue) = fixture().await;
    let build = BuildId("b".into());
    let mut reply = completion(&first, false);
    reply.worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(tokeira_kernel::WorkerVersionStamp::versioned(&build)),
    });
    runtime.complete_workflow_task(reply).await.unwrap();
    let now = runtime.clock.now();
    runtime
        .signal_workflow(
            ExecutionRef {
                namespace_id: first.origin.namespace_id,
                workflow_id: first.workflow_id.clone(),
                run_id: Some(first.run_id),
            },
            SignalRequest {
                signal_name: "signal".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("signal".into()),
                    ..RequestContext::unattributed(now)
                },
                now,
            },
        )
        .await
        .unwrap();
    let LoadedRun::Existing(state) = store.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    assert!(state.assigned_build_id().is_none());
    let pending = state.pending_workflow_task.clone().unwrap();
    assert_eq!(pending.task_type, WorkflowTaskType::Normal);
    let offer = (first.run_key, pending.logical_seq);
    queue.build_id = Some(build);
    let polled = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("worker".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
    assert!(polled.is_none());
    assert!(!runtime.broker.knows_offer(offer).await);

    let registry = crate::discovery::DiscoveryRegistry::default();
    let home =
        crate::discovery::QueueHomeProvider::local_home(runtime.discovery.1.as_ref(), &queue)
            .unwrap();
    let _demand = registry.register_poll(queue.clone(), home, tokio::time::Instant::now());
    let mut pass = crate::discovery::DiscoveryPass::new(
        crate::discovery::WorkflowSource {
            repo: runtime.repo.clone(),
            registry: runtime.worker_deployment_registry.clone(),
        },
        registry,
        runtime.broker.clone(),
        crate::activity_discovery::ActivityDiscovery {
            source: Arc::new(crate::activity_discovery::ActivitySource {
                repo: runtime.repo.clone(),
                registry: runtime.worker_deployment_registry.clone(),
                owner: runtime.shard_owner.clone(),
            }),
            registry: crate::activity_discovery::ActivityDiscoveryRegistry::default(),
            broker: runtime.activity_broker.clone(),
            clock: runtime.clock.clone(),
        },
        tokio_util::sync::CancellationToken::new(),
        None,
    );
    pass.run_once().await;
    pass.join().await;
    assert!(!runtime.broker.knows_offer(offer).await);
    let LoadedRun::Existing(after) = store.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    assert_eq!(after.pending_workflow_task, state.pending_workflow_task);
    assert_eq!(after.transition_seq, state.transition_seq);
    stop(&runtime).await;
}

// A caller without a deadline gets no fresh wait past its first one, however
// long the per-wait budget, so refused tasks cannot hold a poll open
// (common/util.go:663-677 and service/matching/matching_engine.go:691-696 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_refused_start_does_not_extend_a_poll_without_a_caller_deadline() {
    let (store, runtime, first, mut queue) = fixture().await;
    let build = BuildId("b".into());
    let mut reply = completion(&first, false);
    reply.worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(tokeira_kernel::WorkerVersionStamp::versioned(&build)),
    });
    runtime.complete_workflow_task(reply).await.unwrap();
    admit(&runtime, &first, "new").await;
    let LoadedRun::Existing(state) = store.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    let offer = (
        first.run_key,
        state.pending_workflow_task.unwrap().logical_seq,
    );
    assert!(runtime.broker.knows_offer(offer).await);
    queue.build_id = Some(build);
    let wait = std::time::Duration::from_secs(1);
    let polled_at = tokio::time::Instant::now();
    let polled = runtime
        .poll_workflow_activation_within(
            queue,
            None,
            false,
            WorkerIdentity("worker".into()),
            wait,
            None,
            &|| std::time::Duration::from_secs(3600),
        )
        .await
        .unwrap();
    assert!(polled.is_none());
    assert!(!runtime.broker.knows_offer(offer).await);
    assert_eq!(tokio::time::Instant::now(), polled_at + wait);
    stop(&runtime).await;
}

#[tokio::test]
async fn speculative_version_refusal_only_clears_sticky_affinity() {
    for page in [false, true] {
        let (store, runtime, first, _) = fixture().await;
        admit(&runtime, &first, "new").await;
        let mut request = completion(&first, true);
        request.sticky = Some(StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("inline-cache".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        let inline = runtime
            .complete_workflow_task_with_result(request)
            .await
            .unwrap()
            .workflow_task
            .unwrap();
        let LoadedRun::Existing(before) = store.load_run(first.run_key).await.unwrap() else {
            panic!("missing run")
        };
        assert!(before.sticky.is_some());
        assert_eq!(
            before.pending_workflow_task.as_ref().unwrap().task_type,
            WorkflowTaskType::Speculative
        );
        let history = store.history_snapshot().await;
        let mut request = completion(&inline, false);
        request.versioning_behavior = tokeira_kernel::VersioningBehavior::Pinned;
        let error = if page {
            runtime
                .reject_paginated_workflow_task(request, "ns", CompletionDeployment::None)
                .await
                .unwrap_err()
        } else {
            runtime
                .complete_workflow_task_with_deployment(request, CompletionDeployment::None)
                .await
                .unwrap_err()
        };
        assert_eq!(
            error.downcast_ref::<crate::WorkflowTaskPageError>(),
            Some(&crate::WorkflowTaskPageError::MissingDeployment)
        );
        let LoadedRun::Existing(after) = store.load_run(first.run_key).await.unwrap() else {
            panic!("missing run")
        };
        assert!(after.sticky.is_none());
        assert_eq!(after.pending_workflow_task, before.pending_workflow_task);
        assert_eq!(after.admitted_updates, before.admitted_updates);
        assert_eq!(store.history_snapshot().await, history);
        stop(&runtime).await;
    }
}

#[tokio::test]
async fn options_update_fences_an_activity_offer_already_in_matching() {
    let (store, runtime, first, queue) = fixture().await;
    let mut schedule = completion_eager_tests::schedule("waiting", false);
    let WorkflowCommand::ScheduleActivity {
        request_eager_execution,
        ..
    } = &mut schedule
    else {
        panic!("expected an activity")
    };
    *request_eager_execution = false;
    let mut request = completion(&first, false);
    request.commands.push(schedule);
    runtime.complete_workflow_task(request).await.unwrap();
    let queue = QueueKey {
        task_kind: TaskKind::Activity,
        task_queue: TaskQueueName("activities".into()),
        ..queue
    };
    let worker = WorkerIdentity("activity-worker".into());
    let poll = || {
        runtime.poll_activity_task_offer(
            queue.clone(),
            worker.clone(),
            std::time::Duration::from_secs(2),
        )
    };
    let old = poll().await.unwrap().unwrap();
    let stamp = old.task.stamp;
    let result = runtime
        .update_workflow_execution_options(
            ExecutionRef {
                namespace_id: queue.namespace_id,
                workflow_id: first.workflow_id,
                run_id: Some(first.run_id),
            },
            VersioningOverrideChange::Set(tokeira_kernel::VersioningOverride::AutoUpgrade),
            FieldChange::Unchanged,
            RequestContext::unattributed(OffsetDateTime::now_utc()),
            None,
            crate::VersionReactivation::Unchecked,
        )
        .await
        .unwrap();
    let CommitResult::Applied { new_state } = result else {
        panic!("missing commit")
    };
    assert_eq!(new_state.activities["waiting"].stamp, stamp + 1);
    assert!(
        runtime
            .start_activity_task_offer(old, worker.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.load_run(first.run_key).await.unwrap(),
        LoadedRun::Existing(new_state)
    );
    let replacement = poll().await.unwrap().unwrap();
    assert_eq!(replacement.task.stamp, stamp + 1);
    assert!(
        runtime
            .start_activity_task_offer(replacement, worker)
            .await
            .unwrap()
            .is_some()
    );
    stop(&runtime).await;
}

#[tokio::test]
async fn late_speculative_refusal_preserves_successor_sticky_affinity() {
    let (store, runtime, first, _) = fixture().await;
    admit(&runtime, &first, "first").await;
    let sticky = |queue: &str| {
        Some(StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName(queue.into()),
            schedule_to_start_timeout: Duration::seconds(5),
        })
    };
    let mut request = completion(&first, true);
    request.sticky = sticky("old-cache");
    let old = runtime
        .complete_workflow_task_with_result(request)
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    let before = store.load_run(first.run_key).await.unwrap();
    assert!(workflow_task::speculative_sticky_matches(
        &before, &old.token
    ));
    assert_eq!(
        runtime
            .pending_update_transports(first.run_key, false)
            .len(),
        1
    );
    admit(&runtime, &old, "second").await;
    let mut reject = completion(&old, true);
    reject.sticky = sticky("new-cache");
    reject.commands.push(WorkflowCommand::ProtocolMessage {
        message_id: "reject".into(),
        body: UpdateProtocolBody::Rejected {
            update_id: "first".into(),
            failure: tokeira_types::Payload::new(Vec::new()),
            has_request: true,
        },
    });
    let next = runtime
        .complete_workflow_task_with_result(reject)
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    let successor = store.load_run(first.run_key).await.unwrap();
    assert!(workflow_task::speculative_sticky_matches(
        &successor,
        &next.token
    ));
    let LoadedRun::Existing(state) = &successor else {
        panic!("missing run")
    };
    assert_eq!(state.sticky.as_ref().unwrap().sticky_queue.0, "new-cache");
    runtime.clear_speculative_sticky(&old.token).await;
    assert_eq!(store.load_run(first.run_key).await.unwrap(), successor);
    stop(&runtime).await;
}

#[tokio::test]
async fn inline_speculative_materializes_on_completion_and_timeout() {
    for timeout in [false, true] {
        let (store, runtime, first, queue) = fixture().await;
        admit(&runtime, &first, "new").await;
        let mut request = completion(&first, true);
        request.sticky = Some(StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("inline-cache".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        let inline = runtime
            .complete_workflow_task_with_result(request)
            .await
            .unwrap()
            .workflow_task
            .unwrap();
        let before = store.read_history_to_end(first.run_key, 0).await.unwrap();
        assert!(
            before
                .iter()
                .all(|event| event.event_id < (inline.token.started_event_id - 1))
        );
        no_delivery(&store, &runtime, &queue, &inline).await;
        if timeout {
            let entry = runtime
                .wft_timeout_tracking
                .snapshot()
                .into_iter()
                .find(|entry| entry.run_key == inline.run_key)
                .unwrap();
            assert_eq!(entry.kind, crate::wft_timeout::WftTimeoutKind::StartToClose);
            runtime
                .submit_for_owned_shard(
                    inline.run_key,
                    Command::WorkflowTaskTimedOut(tokeira_kernel::WorkflowTaskTimedOutRequest {
                        logical_seq: inline.token.logical_seq,
                        started_event_id: inline.token.started_event_id,
                        timeout_type: tokeira_kernel::WorkflowTaskTimeoutType::StartToClose,
                        now: inline.started_time + inline.workflow_task_timeout,
                    }),
                )
                .await
                .unwrap();
        } else {
            let mut request = completion(&inline, false);
            request.sticky = Some(StickySpec {
                legacy_deployment: false,
                queue: TaskQueueName("inline-cache".into()),
                schedule_to_start_timeout: Duration::seconds(5),
            });
            request.commands.push(WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            });
            runtime.complete_workflow_task(request).await.unwrap();
        }
        let history = store.read_history_to_end(first.run_key, 0).await.unwrap();
        assert_eq!(
            history
                .iter()
                .filter(|event| event.event_id == (inline.token.started_event_id - 1))
                .count(),
            1
        );
        let scheduled = history
            .iter()
            .find(|event| event.event_id == inline.token.started_event_id - 1)
            .unwrap();
        let tokeira_kernel::HistoryEventKind::WorkflowTaskScheduled { task_queue, .. } =
            &scheduled.kind
        else {
            panic!("materialized schedule");
        };
        assert_eq!(task_queue.0, "inline-cache");
        let started = history
            .iter()
            .find(|event| event.event_id == inline.token.started_event_id)
            .unwrap();
        let tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { identity, .. } = &started.kind
        else {
            panic!("materialized start");
        };
        // v1.31.0 materializes a timed-out speculative start with an empty identity.
        assert_eq!(identity.0, if timeout { "" } else { "a" });
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(&event.kind,
            tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { scheduled_event_id, .. }
                if *scheduled_event_id == (inline.token.started_event_id - 1)))
                .count(),
            1
        );
        if timeout {
            let polled = runtime
                .poll_workflow_task(
                    queue,
                    WorkerIdentity("b".into()),
                    std::time::Duration::from_secs(1),
                )
                .await
                .unwrap()
                .unwrap();
            assert_ne!(polled.token.logical_seq, inline.token.logical_seq);
        }
        stop(&runtime).await;
    }
}

/// The answer of an update whose message follows the command that closes the run.
/// The worker has seen it, so it isn't offered to the successor of the run
/// (`service/history/workflow/update/abort_reason.go:52-61 @ v1.32.0`).
#[tokio::test]
async fn a_message_after_the_close_decides_the_updates_answer() {
    let (_store, runtime, first, _queue) = fixture().await;
    let mut answers = Vec::new();
    for id in ["accepted", "empty", "rejected", "unanswered"] {
        admit(&runtime, &first, id).await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        assert!(runtime.update_registry.attach_waiter(
            first.run_key,
            id,
            UpdateWaitPolicy::Completed,
            tx,
        ));
        answers.push(rx);
    }
    let LoadedRun::Existing(state) = runtime.repo.load_run(first.run_key).await.unwrap() else {
        panic!("missing run")
    };
    let mut request = completion(&first, false);
    request.commands = vec![
        WorkflowCommand::ContinueAsNew {
            inherit_build_id: false,
            new_run_id: tokeira_types::RunId::new(),
            workflow_type: state.workflow_type.clone(),
            task_queue: state.task_queue.clone(),
            input: Payloads::default(),
            memo: Default::default(),
            search_attributes: Default::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: state.workflow_task_timeout,
            retry_policy: None,
            header: None,
            initial_versioning_behavior: Default::default(),
            successor_versioning_info: None,
        },
        WorkflowCommand::ProtocolMessage {
            message_id: "accept".into(),
            body: UpdateProtocolBody::Accepted {
                update_id: "accepted".into(),
                accepted_request: None,
                sequencing_event_id: 1,
            },
        },
        WorkflowCommand::ProtocolMessage {
            message_id: "respond".into(),
            body: UpdateProtocolBody::CompletedWithEmptyOutcome {
                update_id: "empty".into(),
                identity: String::new(),
                meta_update_id: Some("empty".into()),
            },
        },
        WorkflowCommand::ProtocolMessage {
            message_id: "reject".into(),
            body: UpdateProtocolBody::Rejected {
                update_id: "rejected".into(),
                failure: tokeira_types::Payload::new(b"no".to_vec()),
                has_request: true,
            },
        },
    ];
    runtime.complete_workflow_task(request).await.unwrap();
    let mut answers = answers.into_iter();
    for answered in ["accepted", "empty"] {
        assert!(
            matches!(
                answers.next().unwrap().await,
                Ok(crate::update::UpdateResolution::AbortedByClosingWorkflow)
            ),
            "{answered}"
        );
    }
    assert!(matches!(
        answers.next().unwrap().await,
        Ok(crate::update::UpdateResolution::Rejected { .. })
    ));
    assert!(matches!(
        answers.next().unwrap().await,
        Ok(crate::update::UpdateResolution::WorkflowContinuing)
    ));
    stop(&runtime).await;
}

#[tokio::test]
async fn update_only_without_return_is_normal_and_pollable() {
    let (store, runtime, first, queue) = fixture().await;
    admit(&runtime, &first, "new").await;
    let outcome = runtime
        .complete_workflow_task_with_result(completion(&first, false))
        .await
        .unwrap();
    assert!(outcome.workflow_task.is_none());
    let CommitResult::Applied { new_state } = outcome.commit else {
        panic!("commit");
    };
    assert_eq!(
        new_state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Normal
    );
    let polled = runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("b".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(polled.token.started_event_id > new_state.last_event_id);
    assert!(matches!(
        store.load_run(first.run_key).await.unwrap(),
        LoadedRun::Existing(_)
    ));
    stop(&runtime).await;
}

#[tokio::test]
async fn heartbeat_preserves_sent_updates_and_attaches_new_admissions() {
    let (_store, runtime, first, _queue) = fixture().await;
    admit(&runtime, &first, "sent").await;
    let first = runtime
        .complete_workflow_task_with_result(completion(&first, true))
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    assert_eq!(
        runtime
            .pending_update_transports(first.run_key, false)
            .len(),
        1
    );
    admit(&runtime, &first, "during-completion").await;
    let mut request = completion(&first, true);
    request.force_new_workflow_task = true;
    let inline = runtime
        .complete_workflow_task_with_result(request)
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    let messages = runtime.pending_update_transports(inline.run_key, inline.token.attempt > 1);
    assert_eq!(
        messages
            .iter()
            .map(|message| message.update_id.as_str())
            .collect::<Vec<_>>(),
        ["during-completion"]
    );
    assert_eq!(
        runtime.update_registry.sent_update_ids(first.run_key).len(),
        2
    );
    stop(&runtime).await;
}

#[tokio::test]
async fn lost_inline_reply_reloads_started_and_times_out_before_poll_delivery() {
    let (store, runtime, first, queue) = fixture().await;
    let mut request = completion(&first, true);
    request.force_new_workflow_task = true;
    request.sticky = Some(StickySpec {
        legacy_deployment: false,
        queue: TaskQueueName("sticky-a".into()),
        schedule_to_start_timeout: Duration::seconds(5),
    });
    let outcome = runtime
        .complete_workflow_task_with_result(request)
        .await
        .unwrap();
    let inline = outcome.workflow_task.unwrap();
    let entry = runtime
        .wft_timeout_tracking
        .snapshot()
        .into_iter()
        .find(|entry| entry.run_key == inline.run_key)
        .unwrap();
    assert_eq!(entry.started_event_id, inline.token.started_event_id);
    assert_eq!(entry.kind, crate::wft_timeout::WftTimeoutKind::StartToClose);
    no_delivery(&store, &runtime, &queue, &inline).await;
    stop(&runtime).await;
    let restored =
        Arc::new(InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap());
    tokeira_storage::prepare_execution_placement(restored.as_ref())
        .await
        .unwrap();
    restored.ensure_outbound_prepared().await.unwrap();
    let reloaded = TokeiraRuntime::new(
        restored.clone(),
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    reloaded.ready().await.unwrap();
    no_delivery(&restored, &reloaded, &queue, &inline).await;
    let entries = reloaded.wft_timeout_tracking.snapshot();
    assert!(entries.iter().any(
        |entry| entry.started_event_id == inline.token.started_event_id
            && entry.kind == crate::wft_timeout::WftTimeoutKind::StartToClose
    ));
    let at_deadline = inline.started_time + inline.workflow_task_timeout + Duration::nanoseconds(1);
    assert!(crate::wft_timeout::evaluate_wft_timeout(
        &entry,
        at_deadline
    ));
    reloaded
        .submit_for_owned_shard(
            inline.run_key,
            Command::WorkflowTaskTimedOut(tokeira_kernel::WorkflowTaskTimedOutRequest {
                logical_seq: inline.token.logical_seq,
                started_event_id: inline.token.started_event_id,
                timeout_type: tokeira_kernel::WorkflowTaskTimeoutType::StartToClose,
                now: at_deadline,
            }),
        )
        .await
        .unwrap();
    let retried = reloaded
        .poll_workflow_task(
            queue,
            WorkerIdentity("b".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retried.token.attempt, inline.token.attempt);
    assert_ne!(retried.token.logical_seq, inline.token.logical_seq);
    stop(&reloaded).await;
}

#[tokio::test]
async fn page_checks_previous_worker_stamp_before_pagination() {
    let (store, runtime, first, _) = fixture().await;
    let mut initial = completion(&first, true);
    initial.force_new_workflow_task = true;
    initial.worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(tokeira_kernel::WorkerVersionStamp {
            build_id: "build".into(),
            use_versioning: true,
        }),
    });
    let started = runtime
        .complete_workflow_task_with_result(initial)
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    let before = store.load_run(first.run_key).await.unwrap();
    let request = completion(&started, false);
    let error = runtime
        .reject_paginated_workflow_task(request.clone(), "ns", CompletionDeployment::Legacy)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<crate::WorkflowTaskPageError>(),
        Some(&crate::WorkflowTaskPageError::VersioningRequired)
    );
    let error = runtime
        .reject_paginated_workflow_task(request, "ns", CompletionDeployment::VersionedOptions)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<crate::WorkflowTaskPageError>(),
        Some(&crate::WorkflowTaskPageError::Disabled("ns".into()))
    );
    assert_eq!(store.load_run(first.run_key).await.unwrap(), before);
    stop(&runtime).await;
}

#[tokio::test]
async fn page_checks_task_and_pause_before_versioning() {
    let (store, runtime, first, _) = fixture().await;
    let mut request = completion(&first, false);
    request.versioning_behavior = tokeira_kernel::VersioningBehavior::Pinned;
    let error = runtime
        .reject_paginated_workflow_task(request.clone(), "ns", CompletionDeployment::None)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<crate::WorkflowTaskPageError>(),
        Some(&crate::WorkflowTaskPageError::MissingDeployment)
    );
    let error = runtime
        .reject_paginated_workflow_task(request.clone(), "ns", CompletionDeployment::Legacy)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<crate::WorkflowTaskPageError>(),
        Some(&crate::WorkflowTaskPageError::Disabled("ns".into()))
    );
    runtime
        .submit(
            first.run_key,
            Command::PauseWorkflow(PauseWorkflowRequest {
                identity: "operator".into(),
                reason: "pause".into(),
                request: RequestContext::unattributed(first.started_time),
                now: first.started_time,
            }),
        )
        .await
        .unwrap();
    let before = store.load_run(first.run_key).await.unwrap();
    request.force_new_workflow_task = true;
    let error = runtime
        .reject_paginated_workflow_task(request.clone(), "ns", CompletionDeployment::None)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(
            tokeira_kernel::Reject::ForcedWorkflowTaskWhilePaused
        ))
    ));
    request.token.attempt += 1;
    let error = runtime
        .reject_paginated_workflow_task(request, "ns", CompletionDeployment::None)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(
            tokeira_kernel::Reject::WorkflowTaskTokenMismatch
        ))
    ));
    assert_eq!(store.load_run(first.run_key).await.unwrap(), before);
    stop(&runtime).await;
}

#[tokio::test]
async fn failed_completion_never_returns_inline_work() {
    let (store, runtime, first, queue) = fixture().await;
    let mut request = completion(&first, true);
    request.force_new_workflow_task = true;
    request
        .commands
        .push(WorkflowCommand::RequestCancelActivity {
            scheduled_event_id: 999,
        });
    assert!(
        runtime
            .complete_workflow_task_with_result(request)
            .await
            .is_err()
    );
    let LoadedRun::Existing(state) = store.load_run(first.run_key).await.unwrap() else {
        panic!("run");
    };
    assert!(
        state
            .pending_workflow_task
            .as_ref()
            .unwrap()
            .started_event_id
            .is_none()
    );
    assert!(
        runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("b".into()),
                std::time::Duration::from_secs(1)
            )
            .await
            .unwrap()
            .is_some()
    );
    stop(&runtime).await;
}

#[tokio::test]
async fn completion_inline_scope_denial_leaves_task_for_authorized_poll() {
    let store = Arc::new(InMemoryStore::default());
    let runtime = TokeiraRuntime::new(
        store.clone(),
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    )
    .with_worker_deployment_repository(store);
    let mut start = tests::sample_start_request(None, None);
    start.deployment = Some(tokeira_types::DeploymentId("workers".into()));
    start.build_id = Some(tokeira_types::BuildId("build".into()));
    let queue = QueueKey {
        namespace_id: start.namespace_id,
        task_queue: start.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: start.deployment.clone(),
        build_id: start.build_id.clone(),
    };
    let registry = runtime.deployment_registry().unwrap();
    let deployment_name = DeploymentName("workers".into());
    let build_id = StoredBuildId("build".into());
    registry
        .register_polled_deployment(RegisterPolledDeployment {
            namespace_id: queue.namespace_id,
            deployment_name: deployment_name.clone(),
            build_id: build_id.clone(),
            task_queue: queue.task_queue.0.clone(),
            task_queue_type: DeploymentTaskQueueType::Workflow,
            identity: "a".into(),
        })
        .await
        .unwrap();
    registry
        .set_current_version(SetCurrent {
            namespace_id: queue.namespace_id,
            deployment_name,
            build_id: Some(build_id),
            conflict_token: None,
            identity: "operator".into(),
            allow_no_pollers: false,
            ignore_missing_task_queues: false,
        })
        .await
        .unwrap();
    runtime.start_workflow(start).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("a".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let mut request = completion(&first, true);
    request.force_new_workflow_task = true;
    request.versioning_behavior = tokeira_kernel::VersioningBehavior::AutoUpgrade;
    request.deployment_version = Some(tokeira_kernel::WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "build".into(),
    });
    request.inline_workflow_task.as_mut().unwrap().scope =
        Some(tokeira_kernel::CompletionWorkflowTaskScope {
            namespace_id: queue.namespace_id,
            normal_task_queues: vec![TaskQueueName("other".into())],
            deployment: queue.deployment.clone().unwrap(),
            build_id: queue.build_id.clone().unwrap(),
        });
    let denied = runtime
        .complete_workflow_task_with_result(request)
        .await
        .unwrap();
    assert!(denied.workflow_task.is_none());
    let polled = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("b".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let mut request = completion(&polled, true);
    request.force_new_workflow_task = true;
    request.versioning_behavior = tokeira_kernel::VersioningBehavior::AutoUpgrade;
    request.deployment_version = Some(tokeira_kernel::WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "build".into(),
    });
    request.sticky = Some(StickySpec {
        legacy_deployment: false,
        queue: TaskQueueName("b-cache".into()),
        schedule_to_start_timeout: Duration::seconds(5),
    });
    request.inline_workflow_task.as_mut().unwrap().scope =
        Some(tokeira_kernel::CompletionWorkflowTaskScope {
            namespace_id: queue.namespace_id,
            normal_task_queues: vec![queue.task_queue.clone()],
            deployment: queue.deployment.unwrap(),
            build_id: queue.build_id.unwrap(),
        });
    let allowed = runtime
        .complete_workflow_task_with_result(request)
        .await
        .unwrap();
    assert!(allowed.workflow_task.is_some());
    let CommitResult::Applied { new_state } = allowed.commit else {
        panic!("commit");
    };
    assert_eq!(new_state.sticky.unwrap().sticky_queue.0, "b-cache");
    stop(&runtime).await;
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]
    // Feature: v132-gated-surfaces, Property 4: paginated completions leave the run unchanged
    // Even a page that could fail the task or start a successor cannot publish effects.
    #[test]
    fn paginated_completion_never_commits(
        return_new in proptest::bool::ANY,
        force_new in proptest::bool::ANY,
        invalid_command in proptest::bool::ANY,
        namespace in "[a-z][a-z0-9-]{0,30}",
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (store, runtime, first, queue) = fixture().await;
            let before = store.load_run(first.run_key).await.unwrap();
            let history = store.read_history_to_end(first.run_key, 0).await.unwrap();
            let mut request = completion(&first, return_new);
            request.force_new_workflow_task = force_new;
            if invalid_command {
                request.commands.push(WorkflowCommand::RequestCancelActivity { scheduled_event_id: i64::MAX });
            }
            let error = runtime.reject_paginated_workflow_task(request, &namespace, CompletionDeployment::None).await.unwrap_err();
            assert_eq!(error.downcast_ref::<crate::WorkflowTaskPageError>(),
                Some(&crate::WorkflowTaskPageError::Disabled(namespace)));
            assert_eq!(store.load_run(first.run_key).await.unwrap(), before);
            assert_eq!(store.read_history_to_end(first.run_key, 0).await.unwrap(), history);
            no_delivery(&store, &runtime, &queue, &first).await;
            stop(&runtime).await;
        });
    }

    // Feature: api-conformance-wft-completion, Property 3
    // Polls and reloads cannot add a second start to a completion-owned incarnation.
    #[test]
    fn completion_inline_generated_commits_offers_and_reload(
        return_new in proptest::bool::ANY, sticky in proptest::bool::ANY,
        update in proptest::bool::ANY, failed in proptest::bool::ANY, reload in proptest::bool::ANY,
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (store, runtime, first, queue) = fixture().await;
            if update { admit(&runtime, &first, "mid-task").await; }
            let LoadedRun::Existing(before) = store.load_run(first.run_key).await.unwrap() else { panic!("run"); };
            let mut request = completion(&first, return_new);
            request.force_new_workflow_task = !update;
            request.sticky = sticky.then(|| StickySpec { legacy_deployment: false, queue: TaskQueueName("cache".into()), schedule_to_start_timeout: Duration::seconds(5) });
            if failed { request.commands.push(WorkflowCommand::RequestCancelActivity { scheduled_event_id: i64::MAX }); }
            let outcome = runtime.complete_workflow_task_with_result(request).await;
            let LoadedRun::Existing(after) = store.load_run(first.run_key).await.unwrap() else { panic!("run"); };
            assert_eq!(after.transition_seq.0, before.transition_seq.0 + 1);
            assert_eq!(outcome.is_err(), failed);
            let should_start = return_new && !failed;
            assert_eq!(after.pending_workflow_task.as_ref().unwrap().started_event_id.is_some(), should_start);
            if should_start {
                let inline = outcome.unwrap().workflow_task.unwrap();
                no_delivery(&store, &runtime, &queue, &inline).await;
                stop(&runtime).await;
                if reload {
                    let restored = Arc::new(InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap());
                    tokeira_storage::prepare_execution_placement(restored.as_ref()).await.unwrap();
                    restored.ensure_outbound_prepared().await.unwrap();
                    let next = TokeiraRuntime::new(restored.clone(), 1, LaneConfig::default(), TimerScannerConfig::default(), WorkflowTimeoutScannerConfig::default());
                    next.ready().await.unwrap();
                    no_delivery(&restored, &next, &queue, &inline).await;
                    let LoadedRun::Existing(reloaded) = restored.load_run(first.run_key).await.unwrap() else { panic!("run"); };
                    assert_eq!(reloaded.transition_seq, after.transition_seq);
                    assert_eq!(reloaded.pending_workflow_task.unwrap().started_event_id, Some(inline.token.started_event_id));
                    stop(&next).await;
                }
            } else {
                let polled = runtime.poll_workflow_task(queue, WorkerIdentity("b".into()), std::time::Duration::from_secs(1)).await.unwrap().unwrap();
                assert_eq!(polled.token.logical_seq, after.pending_workflow_task.unwrap().logical_seq);
                let LoadedRun::Existing(polled_state) = store.load_run(first.run_key).await.unwrap() else { panic!("run"); };
                assert_eq!(polled_state.transition_seq.0, after.transition_seq.0 + 1);
                stop(&runtime).await;
            }
        });
    }
}
