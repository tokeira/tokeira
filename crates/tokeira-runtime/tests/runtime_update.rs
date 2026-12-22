use std::{sync::Arc, time::Instant};

use anyhow::Result;
use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    StartRequest, UpdateProtocolBody, WorkflowCommand, WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    AdmittedUpdateRequest, LaneConfig, TimerScannerConfig, TokeiraRuntime, UpdateLifecycleError,
    UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
use tokeira_types::{
    ExecutionRef, Headers, Memo, NamespaceId, Payload, Payloads, QueueKey, RequestContext,
    RequestId, SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};

#[tokio::test]
async fn update_completed_notifies_waiting_caller() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-complete".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let runtime_for_update = runtime.clone();
    let workflow_id_for_update = workflow_id.clone();
    let caller = tokio::spawn(async move {
        runtime_for_update
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id_for_update,
                    run_id: None,
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "set-value".to_string(),
                    payloads("input"),
                ),
                request_context("update-1"),
                Duration::milliseconds(200),
                UpdateWaitPolicy::Completed,
                0,
                false,
            )
            .await
    });

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "set-value".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateCompleted {
                    update_id: "update-1".into(),
                    result: payloads("done"),
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let outcome = caller.await.unwrap()?;
    assert_eq!(outcome.stage, UpdateLifecycleStage::Completed);
    assert_eq!(
        outcome.outcome,
        Some(UpdateOutcome::Completed {
            accepted_event_id: 5,
            result: payloads("done"),
        })
    );
    Ok(())
}

#[tokio::test]
async fn update_rejected_notifies_waiting_caller() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-reject".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let runtime_for_update = runtime.clone();
    let workflow_id_for_update = workflow_id.clone();
    let caller = tokio::spawn(async move {
        runtime_for_update
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id_for_update,
                    run_id: None,
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "reject-me".to_string(),
                    payloads("input"),
                ),
                request_context("update-1"),
                Duration::milliseconds(200),
                UpdateWaitPolicy::Completed,
                0,
                false,
            )
            .await
    });

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "reject-me".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateRejected {
                    update_id: "update-1".into(),
                    failure: payload("nope"),
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let outcome = caller.await.unwrap()?;
    assert_eq!(outcome.stage, UpdateLifecycleStage::Completed);
    assert_eq!(
        outcome.outcome,
        Some(UpdateOutcome::Rejected {
            accepted_event_id: 0,
            failure: payload("nope"),
        })
    );
    Ok(())
}

#[tokio::test]
async fn update_accepted_wait_returns_stage_without_outcome() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-accepted".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let runtime_for_update = runtime.clone();
    let workflow_id_for_update = workflow_id.clone();
    let caller = tokio::spawn(async move {
        runtime_for_update
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id_for_update,
                    run_id: None,
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "accept-only".to_string(),
                    payloads("input"),
                ),
                request_context("update-1"),
                Duration::milliseconds(200),
                UpdateWaitPolicy::Accepted,
                0,
                false,
            )
            .await
    });

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ProtocolMessage {
                message_id: "msg-accept-update-1".into(),
                body: UpdateProtocolBody::Accepted {
                    accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                        "update-1".to_string(),
                        "accept-only".to_string(),
                        payloads("input"),
                    )),
                    update_id: "update-1".into(),
                    sequencing_event_id: 1,
                },
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let snapshot = caller.await.unwrap()?;
    let state = match store.load_run(run_key).await? {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => anyhow::bail!("run disappeared"),
    };
    assert_eq!(snapshot.stage, UpdateLifecycleStage::Accepted);
    assert!(snapshot.outcome.is_none());
    assert_eq!(snapshot.update_id, "update-1");
    assert_eq!(snapshot.update_name, "accept-only");
    assert_eq!(snapshot.workflow_execution.run_id, Some(state.run_id));
    Ok(())
}

#[tokio::test]
async fn poll_update_reports_current_stage_and_unknown_not_found() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = make_runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-poll-current".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let admitted = runtime
        .update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-1".to_string(),
                "current-stage".to_string(),
                payloads("input"),
            ),
            request_context("update-1"),
            Duration::milliseconds(200),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await?;
    assert_eq!(admitted.stage, UpdateLifecycleStage::Admitted);

    let unspecified = runtime
        .poll_workflow_update(
            admitted.workflow_execution.clone(),
            "update-1".into(),
            UpdateWaitPolicy::Unspecified,
            Duration::milliseconds(200),
        )
        .await?;
    assert_eq!(unspecified.stage, UpdateLifecycleStage::Admitted);

    let admitted_poll = runtime
        .poll_workflow_update(
            admitted.workflow_execution.clone(),
            "update-1".into(),
            UpdateWaitPolicy::Admitted,
            Duration::milliseconds(200),
        )
        .await?;
    assert_eq!(admitted_poll.stage, UpdateLifecycleStage::Admitted);

    let error = runtime
        .poll_workflow_update(
            admitted.workflow_execution,
            "missing-update".into(),
            UpdateWaitPolicy::Unspecified,
            Duration::milliseconds(200),
        )
        .await
        .expect_err("unknown update should be reported as not found");
    let lifecycle_error = error
        .downcast_ref::<UpdateLifecycleError>()
        .expect("unknown update should use lifecycle error");
    assert!(matches!(
        lifecycle_error,
        UpdateLifecycleError::UpdateNotFound { run_key: key, update_id }
            if *key == run_key && update_id == "missing-update"
    ));
    Ok(())
}

#[tokio::test]
async fn poll_update_waits_for_history_stage_or_returns_reached_stage() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-poll-history".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let runtime_for_update = runtime.clone();
    let workflow_id_for_update = workflow_id.clone();
    let caller = tokio::spawn(async move {
        runtime_for_update
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id_for_update,
                    run_id: None,
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "history-stage".to_string(),
                    payloads("input"),
                ),
                request_context("update-1"),
                Duration::milliseconds(200),
                UpdateWaitPolicy::Accepted,
                0,
                false,
            )
            .await
    });

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ProtocolMessage {
                message_id: "msg-accept-update-1".into(),
                body: UpdateProtocolBody::Accepted {
                    accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                        "update-1".to_string(),
                        "history-stage".to_string(),
                        payloads("input"),
                    )),
                    update_id: "update-1".into(),
                    sequencing_event_id: 1,
                },
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let accepted = caller.await.unwrap()?;
    let accepted_poll = runtime
        .poll_workflow_update(
            accepted.workflow_execution.clone(),
            "update-1".into(),
            UpdateWaitPolicy::Accepted,
            Duration::milliseconds(200),
        )
        .await?;
    assert_eq!(accepted_poll.stage, UpdateLifecycleStage::Accepted);

    let completed_poll = runtime
        .poll_workflow_update(
            accepted.workflow_execution,
            "update-1".into(),
            UpdateWaitPolicy::Completed,
            Duration::milliseconds(1),
        )
        .await?;
    assert_eq!(completed_poll.stage, UpdateLifecycleStage::Accepted);
    assert!(completed_poll.outcome.is_none());
    Ok(())
}

#[tokio::test]
async fn terminal_update_outcome_survives_runtime_recreation() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-restart-outcome".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let admitted = runtime
        .update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-1".to_string(),
                "restart-success".to_string(),
                payloads("input"),
            ),
            request_context("update-1"),
            Duration::milliseconds(200),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await?;
    assert_eq!(admitted.stage, UpdateLifecycleStage::Admitted);

    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "restart-success".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateCompleted {
                    update_id: "update-1".into(),
                    result: payloads("survived"),
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let before_restart = runtime
        .poll_workflow_update(
            admitted.workflow_execution.clone(),
            "update-1".into(),
            UpdateWaitPolicy::Completed,
            Duration::milliseconds(200),
        )
        .await?;
    let restarted_runtime = make_runtime(store.clone());
    let after_restart = restarted_runtime
        .poll_workflow_update(
            admitted.workflow_execution,
            "update-1".into(),
            UpdateWaitPolicy::Completed,
            Duration::milliseconds(200),
        )
        .await?;
    assert_eq!(after_restart, before_restart);
    assert_eq!(
        after_restart.outcome,
        Some(UpdateOutcome::Completed {
            accepted_event_id: 5,
            result: payloads("survived"),
        })
    );

    let history = store.read_history_to_end(run_key, 0).await?;
    let terminal_events = history
        .iter()
        .filter(|event| {
            // The kernel emits the current completed form (V3); the earlier
            // forms stay decode-only.
            matches!(
                &event.kind,
                tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompleted {
                    update_id,
                    ..
                } | tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                    update_id,
                    ..
                } if update_id == "update-1"
            )
        })
        .count();
    assert_eq!(terminal_events, 1);
    Ok(())
}

// The worker's response sets an outcome that holds neither a success nor a
// failure. Every reader gets that outcome from the completed event: the caller
// that waits, a repeat of the update, and a poll after a restart
// (update/update.go:775-816, mutable_state_impl.go:1535-1580 @ v1.32.0).
// Feature: v132-lifecycle-fidelity, Property 36: every reader gets the outcome that the worker sent
#[tokio::test]
async fn an_empty_update_outcome_reaches_every_reader() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-empty-outcome".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let update = |runtime: Arc<TokeiraRuntime<InMemoryStore>>, request_id: &'static str| {
        let workflow_id = workflow_id.clone();
        async move {
            runtime
                .update_workflow(
                    ExecutionRef {
                        namespace_id,
                        workflow_id,
                        run_id: None,
                    },
                    tokeira_kernel::AdmittedUpdateRequest::new(
                        "update-1".to_string(),
                        "set-value".to_string(),
                        payloads("input"),
                    ),
                    request_context(request_id),
                    Duration::seconds(10),
                    UpdateWaitPolicy::Completed,
                    0,
                    false,
                )
                .await
        }
    };
    let caller = tokio::spawn(update(runtime.clone(), "first"));

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "set-value".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-complete-update-1".into(),
                    body: UpdateProtocolBody::CompletedWithEmptyOutcome {
                        update_id: "update-1".into(),
                        identity: "worker-a".into(),
                        meta_update_id: Some("update-1".into()),
                    },
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: vec!["update-1".into()],
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let waited = caller.await.unwrap()?;
    let expected = Some(UpdateOutcome::CompletedEmpty {
        accepted_event_id: 5,
    });
    assert_eq!(waited.stage, UpdateLifecycleStage::Completed);
    assert_eq!(waited.outcome, expected);

    let repeated = update(runtime.clone(), "second").await?;
    assert_eq!(repeated.stage, UpdateLifecycleStage::Completed);
    assert_eq!(repeated.outcome, expected);

    let restarted = make_runtime(store.clone())
        .poll_workflow_update(
            waited.workflow_execution,
            "update-1".into(),
            UpdateWaitPolicy::Completed,
            Duration::seconds(10),
        )
        .await?;
    assert_eq!(restarted.stage, UpdateLifecycleStage::Completed);
    assert_eq!(restarted.outcome, expected);
    Ok(())
}

#[tokio::test]
async fn poll_update_is_read_only_for_known_and_unknown_updates() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = make_runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-poll-read-only".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let admitted = runtime
        .update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id,
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-1".to_string(),
                "read-only".to_string(),
                payloads("input"),
            ),
            request_context("update-1"),
            Duration::milliseconds(200),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await?;
    assert_eq!(admitted.stage, UpdateLifecycleStage::Admitted);

    let before_state = match store.load_run(run_key).await? {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => anyhow::bail!("run disappeared"),
    };
    let before_history = store.read_history_to_end(run_key, 0).await?;

    let current = runtime
        .poll_workflow_update(
            admitted.workflow_execution.clone(),
            "update-1".into(),
            UpdateWaitPolicy::Unspecified,
            Duration::milliseconds(200),
        )
        .await?;
    assert_eq!(current.stage, UpdateLifecycleStage::Admitted);

    let unknown_error = runtime
        .poll_workflow_update(
            admitted.workflow_execution,
            "missing-update".into(),
            UpdateWaitPolicy::Unspecified,
            Duration::milliseconds(200),
        )
        .await
        .expect_err("unknown update should be not found");
    assert!(matches!(
        unknown_error.downcast_ref::<UpdateLifecycleError>(),
        Some(UpdateLifecycleError::UpdateNotFound { update_id, .. })
            if update_id == "missing-update"
    ));

    let after_state = match store.load_run(run_key).await? {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => anyhow::bail!("run disappeared"),
    };
    let after_history = store.read_history_to_end(run_key, 0).await?;
    assert_eq!(after_state, before_state);
    assert_eq!(after_history, before_history);
    Ok(())
}

#[tokio::test]
async fn update_timeout_does_not_block_late_completion_commit() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-timeout".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let snapshot = runtime
        .update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-1".to_string(),
                "slow".to_string(),
                payloads("input"),
            ),
            request_context("update-1"),
            Duration::milliseconds(20),
            UpdateWaitPolicy::Completed,
            0,
            false,
        )
        .await
        .expect("server soft timeout should return the reached stage");
    assert_eq!(snapshot.stage, UpdateLifecycleStage::Admitted);
    assert!(snapshot.outcome.is_none());

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "slow".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateCompleted {
                    update_id: "update-1".into(),
                    result: payloads("late"),
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            // The current completed form (V3).
            matches!(
                &event.kind,
                tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                    update_id,
                    outcome: tokeira_kernel::UpdateEventOutcome::Success(result),
                    ..
                } if update_id == "update-1" && result == &payloads("late")
            )
        })
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn run_close_notifies_waiting_update_callers() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-run-close".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    let runtime_for_update = runtime.clone();
    let workflow_id_for_update = workflow_id.clone();
    let caller = tokio::spawn(async move {
        runtime_for_update
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id_for_update,
                    run_id: None,
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "close-me".to_string(),
                    payloads("input"),
                ),
                request_context("update-1"),
                Duration::milliseconds(200),
                UpdateWaitPolicy::Completed,
                0,
                false,
            )
            .await
    });

    wait_for_pending_update(&store, run_key, "update-1").await?;
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CompleteWorkflow {
                result: payloads("closed"),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let error = caller
        .await
        .unwrap()
        .expect_err("run close should fail caller");
    // v1.31.0's AbortedByWorkflowClosingErr: a pre-accepted update aborted by
    // a successor-less close (errors_failures.go:10-35 @ v1.31.0).
    assert!(
        error
            .to_string()
            .contains("workflow update was aborted by closing workflow")
    );
    Ok(())
}

#[tokio::test]
async fn multiple_updates_resolved_in_single_wft() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = Arc::new(make_runtime(store.clone()));
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("update-multi".into());
    let run_key = start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a").await?;

    // Submit two updates concurrently.
    let r1 = runtime.clone();
    let wf1 = workflow_id.clone();
    let caller1 = tokio::spawn(async move {
        r1.update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: wf1,
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-1".to_string(),
                "handler-a".to_string(),
                payloads("input-1"),
            ),
            request_context("update-1"),
            Duration::milliseconds(500),
            UpdateWaitPolicy::Completed,
            0,
            false,
        )
        .await
    });

    let r2 = runtime.clone();
    let wf2 = workflow_id.clone();
    let caller2 = tokio::spawn(async move {
        r2.update_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id: wf2,
                run_id: None,
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                "update-2".to_string(),
                "handler-b".to_string(),
                payloads("input-2"),
            ),
            request_context("update-2"),
            Duration::milliseconds(500),
            UpdateWaitPolicy::Completed,
            0,
            false,
        )
        .await
    });

    // Wait for both updates to be pending.
    wait_for_pending_update(&store, run_key, "update-1").await?;
    wait_for_pending_update(&store, run_key, "update-2").await?;

    // Poll the WFT (may need to poll twice if the
    // kernel scheduled separate WFTs for each update).
    // Complete both updates in a single WFT completion.
    let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-1".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "handler-a".to_string(),
                            payloads("input-1"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateCompleted {
                    update_id: "update-1".into(),
                    result: payloads("result-1"),
                },
                WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept-update-2".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-2".to_string(),
                            "handler-b".to_string(),
                            payloads("input-2"),
                        )),
                        update_id: "update-2".into(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::UpdateCompleted {
                    update_id: "update-2".into(),
                    result: payloads("result-2"),
                },
            ],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let outcome1 = caller1.await.unwrap()?;
    let outcome2 = caller2.await.unwrap()?;

    // Both callers should receive their respective
    // results independently.
    assert_eq!(outcome1.stage, UpdateLifecycleStage::Completed);
    match outcome1.outcome {
        Some(UpdateOutcome::Completed { result, .. }) => {
            assert_eq!(result, payloads("result-1"));
        }
        other => panic!(
            "expected Completed for update-1: \
             {other:?}"
        ),
    }
    assert_eq!(outcome2.stage, UpdateLifecycleStage::Completed);
    match outcome2.outcome {
        Some(UpdateOutcome::Completed { result, .. }) => {
            assert_eq!(result, payloads("result-2"));
        }
        other => panic!(
            "expected Completed for update-2: \
             {other:?}"
        ),
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-lifecycle-fidelity, Property 23: the worker's update request is the request history records
    // The update the worker is given is the request exactly as sent, whether
    // the update reached a running workflow on its own or through an
    // Update-with-Start, or the run an Update-with-Start started
    // (update/update.go:320-352, 563-591; multioperation/api.go:207-223,
    // 235-283 @ v1.32.0).
    #[test]
    fn the_workers_update_request_is_the_request_as_sent(
        fields in proptest::option::of(proptest::collection::btree_map(
            "[a-z]{1,8}",
            proptest::collection::vec(any::<u8>(), 0..8),
            0..3,
        )),
        identity in "[a-z]{0,12}",
        request_id in "[a-z]{0,12}",
        completion_callbacks in proptest::collection::vec(
            proptest::collection::vec(any::<u8>(), 0..8),
            0..3,
        ),
        links in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..8), 0..3),
        path in 0u8..3,
    ) {
        let tokio = tokio::runtime::Runtime::new().unwrap();
        tokio.block_on(async {
            let store = Arc::new(InMemoryStore::default());
            let runtime = make_runtime(store);
            let namespace_id = NamespaceId::new();
            let workflow_id = WorkflowId("update-request".into());
            let header = fields.map(|fields| {
                Headers(
                    fields
                        .into_iter()
                        .map(|(key, data)| {
                            (
                                key,
                                Payload {
                                    data,
                                    metadata: Default::default(),
                                    external_payloads: Vec::new(),
                                },
                            )
                        })
                        .collect(),
                )
            });
            let request = request_context("update");
            let sent = AdmittedUpdateRequest {
                update_id: "update-1".into(),
                identity,
                update_name: "handler".into(),
                header,
                input: Some(payloads("input")),
                request_id,
                completion_callbacks,
                links,
            };
            // 0: UpdateWorkflowExecution on a running workflow; 1: an
            // Update-with-Start that starts the run; 2: one applied to the
            // running workflow under USE_EXISTING.
            if path > 0 {
                if path == 2 {
                    start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a")
                        .await
                        .unwrap();
                }
                let mut start = start_request(namespace_id, workflow_id, "queue-a");
                start.conflict_policy = tokeira_kernel::WorkflowIdConflictPolicy::UseExisting;
                start.request = request_context("update-with-start");
                let result = runtime
                    .execute_multi_operation(
                        start,
                        sent.clone(),
                        request,
                        Duration::milliseconds(50),
                        UpdateWaitPolicy::Admitted,
                        0,
                        false,
                    )
                    .await
                    .unwrap();
                prop_assert_eq!(result.started, path == 1);
            } else {
                start_workflow(&runtime, namespace_id, workflow_id.clone(), "queue-a")
                    .await
                    .unwrap();
                runtime
                    .update_workflow(
                        ExecutionRef {
                            namespace_id,
                            workflow_id,
                            run_id: None,
                        },
                        sent.clone(),
                        request,
                        Duration::milliseconds(50),
                        UpdateWaitPolicy::Admitted,
                        0,
                        false,
                    )
                    .await
                    .unwrap();
            }
            let task = poll_wft(&runtime, workflow_queue(namespace_id, "queue-a"))
                .await
                .unwrap();
            prop_assert_eq!(
                runtime.pending_update_transports(task.run_key, false),
                vec![sent]
            );
            Ok(())
        })?;
    }
}

fn make_runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    )
}

async fn start_workflow(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    task_queue: &str,
) -> Result<tokeira_types::RunKey> {
    let result = runtime
        .start_workflow(start_request(namespace_id, workflow_id, task_queue))
        .await?;
    Ok(match result {
        CommitResult::Applied { new_state } => new_state.run_key,
        other => panic!("unexpected start result: {other:?}"),
    })
}

fn start_request(
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    task_queue: &str,
) -> StartRequest {
    let run_id = tokeira_types::RunId::new();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: tokeira_types::RunKey::new(),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("update-workflow".into()),
        task_queue: TaskQueueName(task_queue.into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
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
        continued_execution_run_id: None,
        attempt: 1,
        first_execution_run_id: None,
        first_run_started_at: None,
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
        request: request_context("start-1"),
        now: OffsetDateTime::now_utc(),
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

async fn poll_wft(
    runtime: &TokeiraRuntime<InMemoryStore>,
    queue: QueueKey,
) -> Result<tokeira_runtime::StartedWorkflowTask> {
    runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("worker-a".into()),
            tokio::time::Duration::from_millis(50),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("expected workflow task"))
}

async fn wait_for_pending_update(
    store: &InMemoryStore,
    run_key: tokeira_types::RunKey,
    update_id: &str,
) -> Result<()> {
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match store.load_run(run_key).await? {
            tokeira_kernel::LoadedRun::Existing(state)
                if state.pending_updates.contains_key(update_id)
                    || state.admitted_updates.contains(update_id) =>
            {
                return Ok(());
            }
            _ => {}
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for pending update");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
}

async fn wait_for_history<F>(
    store: &InMemoryStore,
    run_key: tokeira_types::RunKey,
    predicate: F,
) -> Result<()>
where
    F: Fn(&[tokeira_kernel::HistoryEvent]) -> bool,
{
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let history = store.read_history(run_key, 0, 256).await?;
        if predicate(&history) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for history condition");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
}

fn workflow_queue(namespace_id: NamespaceId, task_queue: &str) -> QueueKey {
    QueueKey {
        namespace_id,
        task_queue: TaskQueueName(task_queue.into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

fn request_context(request_id: &str) -> RequestContext {
    RequestContext {
        request_id: RequestId(request_id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: OffsetDateTime::now_utc(),
    }
}

fn payloads(value: &str) -> Payloads {
    Payloads(vec![Payload {
        data: value.as_bytes().to_vec(),
        metadata: Default::default(),
        external_payloads: Vec::new(),
    }])
}

fn payload(value: &str) -> Payload {
    Payload {
        data: value.as_bytes().to_vec(),
        metadata: Default::default(),
        external_payloads: Vec::new(),
    }
}
