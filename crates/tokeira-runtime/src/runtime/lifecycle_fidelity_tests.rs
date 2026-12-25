//! Properties of resolved execution lineage and update-with-start retries.

use std::{cell::Cell, future::ready};

use proptest::prelude::*;
use tokeira_kernel::{
    BasicKernel, ChildResolution, ChildResolvedRequest, ChildStartConfirmedRequest,
    ChildStartResult, EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
    EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
    EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED, Kernel, ParentClosePolicy, Priority,
    ReplayContext, StartWorkflowTaskRequest, WorkflowCommand, WorkflowState,
    WorkflowTaskCompletedRequest, WorkflowTaskFailedCause, WorkflowTaskFailedRequest,
};
use tokeira_storage::{InMemoryStore, read_probe::ReadProbe};
use tokeira_types::{RequestId, ShardEpoch, WorkflowId, WorkflowTaskToken};

use super::{
    repair_tests::{Point, Repo},
    tests::{deletion_runtime, deletion_start_request},
    *,
};

fn signal_start(start: &StartRequest) -> SignalWithStartRequest {
    let mut value = serde_json::to_value(start).unwrap();
    value["signal_name"] = "signal".into();
    value["signal_input"] = serde_json::to_value(Payloads::default()).unwrap();
    serde_json::from_value(value).unwrap()
}

async fn commit_command(
    repo: &InMemoryStore,
    loaded: LoadedRun,
    command: Command,
    backlinks: bool,
) -> WorkflowState {
    let mut transition = BasicKernel.apply(loaded.clone(), command.clone()).unwrap();
    // As the lane records: with the image only while the override is on.
    crate::signal_backlinks::record(
        repo,
        backlinks.then_some(&loaded),
        &command,
        &mut transition,
    )
    .await
    .unwrap();
    let result = repo
        .commit_transition(
            transition.next_state.run_key,
            transition,
            tokeira_storage::WriteFence::Unfenced,
        )
        .await
        .unwrap();
    let CommitResult::Applied { new_state } = result else {
        panic!("fenced commit: {result:?}")
    };
    new_state
}

async fn start_task(repo: &InMemoryStore, state: WorkflowState, backlinks: bool) -> WorkflowState {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    let request = StartWorkflowTaskRequest {
        worker_version: None,
        logical_seq: pending.logical_seq,
        worker_identity: WorkerIdentity("worker".into()),
        request_id: format!("start-task-{}", pending.logical_seq.0),
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        deployment_transition: None,
        deployment_transition_revision_number: None,
        polled_task_queue: state.task_queue.clone(),
        now: state.started_at,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
    };
    commit_command(
        repo,
        LoadedRun::Existing(state),
        Command::WorkflowTaskStarted(request),
        backlinks,
    )
    .await
}

async fn complete_commands(
    repo: &InMemoryStore,
    mut state: WorkflowState,
    commands: Vec<WorkflowCommand>,
    backlinks: bool,
) -> WorkflowState {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    if pending.started_event_id.is_none() {
        state = start_task(repo, state, backlinks).await;
    }
    commit_command(
        repo,
        LoadedRun::Existing(state.clone()),
        completion(&state, commands),
        backlinks,
    )
    .await
}

fn completion(state: &WorkflowState, commands: Vec<WorkflowCommand>) -> Command {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    let request = WorkflowTaskCompletedRequest {
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        client_discards_speculative_with_events: false,
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
        force_new_workflow_task: true,
        heartbeat: Default::default(),
        eager_activities: Default::default(),
        inline_workflow_task: None,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(state.started_at),
        now: state.started_at,
    };
    Command::WorkflowTaskCompleted(request)
}

fn signal(id: &str, now: OffsetDateTime) -> Command {
    Command::Signal(SignalRequest {
        signal_name: "signal".into(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request: RequestContext {
            request_id: RequestId(id.into()),
            ..RequestContext::unattributed(now)
        },
        now,
    })
}

async fn reset_run_signal_backlinks(enabled: bool) {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    // The base run records nothing, so every entry asserted below comes from
    // the reset run's own events.
    let mut state = commit_command(&repo, LoadedRun::Absent, Command::Start(start), false).await;
    state = commit_command(&repo, LoadedRun::Existing(state), signal("R1", now), false).await;
    state = complete_commands(&repo, state, Vec::new(), false).await;
    state = commit_command(&repo, LoadedRun::Existing(state), signal("R2", now), false).await;
    let base = repo.read_history(state.run_key, 0, 100).await.unwrap();
    let event_id = |wanted: fn(&HistoryEventKind) -> bool| {
        base.iter()
            .find(|event| wanted(&event.kind))
            .map(|event| event.event_id)
            .unwrap()
    };
    let fork = event_id(|kind| matches!(kind, HistoryEventKind::WorkflowTaskCompleted { .. }));
    let signaled = |id: &'static str| {
        base.iter()
            .find(|event| {
                matches!(&event.kind, HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } if request_id == id)
            })
            .map(|event| event.event_id)
            .unwrap()
    };
    assert!(signaled("R1") < fork && fork < signaled("R2"));

    let new_run_id = RunId::new();
    crate::signal_backlinks::force(Some(enabled));
    runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: state.namespace_id,
                workflow_id: state.workflow_id.clone(),
                run_id: Some(state.run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id: fork,
                new_run_id,
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "reset".into(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await
        .unwrap();
    crate::signal_backlinks::force(None);

    let key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    let LoadedRun::Existing(reset) = repo.load_run(key).await.unwrap() else {
        panic!("the reset run exists")
    };
    let signals: Vec<_> = repo
        .read_history(key, 0, 100)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.kind {
            HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } => {
                Some((request_id, event.event_id))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        signals
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        ["R1", "R2"]
    );
    let recorded: Vec<_> = reset
        .request_id_infos
        .iter()
        .filter(|(_, info)| {
            info.event_type == tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32
        })
        .map(|(id, info)| {
            assert!(!info.buffered);
            (id.clone(), info.event_id)
        })
        .collect();
    assert_eq!(recorded, if enabled { signals } else { Vec::new() });
}

/// A reset with the request ID `reset` that reapplies everything after the fork.
fn reset_request(
    fork_event_id: i64,
    new_run_id: RunId,
    now: OffsetDateTime,
) -> tokeira_kernel::ResetRequest {
    tokeira_kernel::ResetRequest {
        fork_event_id,
        new_run_id,
        reapply_exclude_signal: false,
        reapply_exclude_update: false,
        reapply_exclude_nexus: false,
        reapply_exclude_all: false,
        post_reset_versioning_overrides: Vec::new(),
        expected_current_run_key: None,
        reason: "reset".into(),
        request: RequestContext {
            request_id: RequestId("reset".into()),
            ..RequestContext::unattributed(now)
        },
        now,
    }
}

/// The ID of a start that attached to the base run follows a reset, so the new run
/// answers the start's retry. It still takes a signal with that ID.
#[tokio::test]
async fn reset_run_answers_a_start_that_attached_to_its_base() {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let mut attaching = start.clone();
    attaching.run_id = RunId::new();
    attaching.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, attaching.run_id);
    attaching.request.request_id = RequestId("attached".into());
    attaching.conflict_policy = tokeira_kernel::WorkflowIdConflictPolicy::UseExisting;
    attaching.on_conflict_options = Some(tokeira_kernel::OnConflictOptions {
        attach_request_id: true,
        ..Default::default()
    });
    let state = commit_command(&repo, LoadedRun::Absent, Command::Start(start), false).await;
    let state = complete_commands(&repo, state, Vec::new(), false).await;
    let answer = Box::pin(runtime.start_workflow_with_policy(attaching.clone()))
        .await
        .unwrap();
    assert!(
        matches!(answer, StartWorkflowResult::UsedExisting { run_key, .. } if run_key == state.run_key),
        "{answer:?}"
    );
    let workflow = |run_id| ExecutionRef {
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id,
    };
    let new_run_id = RunId::new();
    Box::pin(runtime.reset_workflow(
        workflow(Some(state.run_id)),
        reset_request(state.last_event_id - 1, new_run_id, now),
    ))
    .await
    .unwrap();

    let key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    let retried = Box::pin(runtime.start_workflow_with_policy(attaching))
        .await
        .unwrap();
    assert!(
        matches!(
            retried,
            StartWorkflowResult::Deduped { run_key, started_by_request: false, .. } if run_key == key
        ),
        "{retried:?}"
    );
    let attached = repo
        .read_history(key, 0, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
            )
        })
        .count();
    assert_eq!(attached, 1);
    let Command::Signal(request) = signal("attached", now) else {
        unreachable!()
    };
    let signaled = runtime
        .signal_workflow(workflow(None), request)
        .await
        .unwrap();
    assert!(matches!(signaled, CommitResult::Applied { .. }));
}

/// v1.32.0 adds an ID to a run's set only when the run takes a signal or starts
/// with one, so a reset run holds neither its reset's ID nor those of the signals it
/// copied (`service/history/api/signalworkflow/api.go:87-89`;
/// `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:341`;
/// `service/history/api/create_workflow_util.go:76-77 @ v1.32.0`).
#[tokio::test]
async fn reset_run_takes_a_signal_with_its_resets_or_a_copied_signals_request_id() {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let mut state = commit_command(&repo, LoadedRun::Absent, Command::Start(start), false).await;
    // The reset's own ID is also a copied signal's.
    for id in ["copied", "reset"] {
        state = commit_command(&repo, LoadedRun::Existing(state), signal(id, now), false).await;
    }
    state = complete_commands(&repo, state, Vec::new(), false).await;
    let workflow = |run_id| ExecutionRef {
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id,
    };
    let new_run_id = RunId::new();
    Box::pin(runtime.reset_workflow(
        workflow(Some(state.run_id)),
        reset_request(state.last_event_id - 1, new_run_id, now),
    ))
    .await
    .unwrap();
    let key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    let copied = signaled_events(&repo, key).await;
    assert_eq!(
        copied
            .iter()
            .map(|(id, ..)| id.as_str())
            .collect::<Vec<_>>(),
        ["copied", "reset"]
    );

    for (sent, id) in ["reset", "copied"].into_iter().enumerate() {
        let Command::Signal(request) = signal(id, now) else {
            unreachable!()
        };
        let first = runtime
            .signal_workflow(workflow(None), request.clone())
            .await
            .unwrap();
        assert!(matches!(first, CommitResult::Applied { .. }), "{id}");
        let repeat = runtime
            .signal_workflow(workflow(None), request)
            .await
            .unwrap();
        assert_eq!(repeat, CommitResult::Duplicate, "{id}");
        let events = signaled_events(&repo, key).await;
        assert_eq!(events.len(), copied.len() + sent + 1, "{id}");
        assert_eq!(events.last().unwrap().0, id);
    }
}

/// A closed reset run still counts none of the signals that its reset copied or
/// applied again once a later run has taken over the records of their IDs, and
/// still knows the signals it took itself
/// (`service/history/workflow/mutable_state_impl.go:2511-2530, 2550-2566`;
/// `service/history/ndc/workflow_resetter.go:954-969 @ v1.32.0`).
#[tokio::test]
async fn closed_reset_run_knows_only_the_signals_it_took() {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let mut later = start.clone();
    let mut state = commit_command(&repo, LoadedRun::Absent, Command::Start(start), false).await;
    for id in ["copied", "copied-and-taken"] {
        state = commit_command(&repo, LoadedRun::Existing(state), signal(id, now), false).await;
    }
    state = complete_commands(&repo, state, Vec::new(), false).await;
    let fork = state.last_event_id - 1;
    for id in ["reapplied", "reapplied-and-taken"] {
        state = commit_command(&repo, LoadedRun::Existing(state), signal(id, now), false).await;
    }
    let run = |run_id| ExecutionRef {
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: Some(run_id),
    };
    let send = async |run_id, id: &str| {
        let Command::Signal(request) = signal(id, now) else {
            unreachable!()
        };
        runtime.signal_workflow(run(run_id), request).await
    };
    let reset_run_id = RunId::new();
    Box::pin(runtime.reset_workflow(run(state.run_id), reset_request(fork, reset_run_id, now)))
        .await
        .unwrap();
    let key = RunKey::derive(state.namespace_id, &state.workflow_id, reset_run_id);
    let ids = |signals: Vec<(String, i64, bool)>| {
        signals.into_iter().map(|(id, ..)| id).collect::<Vec<_>>()
    };
    assert_eq!(
        ids(signaled_events(&repo, key).await),
        [
            "copied",
            "copied-and-taken",
            "reapplied",
            "reapplied-and-taken"
        ]
    );
    let taken = ["copied-and-taken", "reapplied-and-taken", "taken"];
    for id in taken {
        let answer = send(reset_run_id, id).await.unwrap();
        assert!(matches!(answer, CommitResult::Applied { .. }), "{id}");
    }

    let LoadedRun::Existing(open) = repo.load_run(key).await.unwrap() else {
        panic!("the reset run exists")
    };
    let terminate = Command::Terminate(replacement_termination(
        RunId::new(),
        RequestContext::unattributed(now),
        now,
    ));
    commit_command(&repo, LoadedRun::Existing(open), terminate, false).await;
    later.run_id = RunId::new();
    later.run_key = RunKey::derive(later.namespace_id, &later.workflow_id, later.run_id);
    let later_run_id = later.run_id;
    commit_command(&repo, LoadedRun::Absent, Command::Start(later), false).await;
    let refused = ["copied", "reapplied"];
    for id in taken.into_iter().chain(refused) {
        let answer = send(later_run_id, id).await.unwrap();
        assert!(matches!(answer, CommitResult::Applied { .. }), "{id}");
    }

    for id in taken {
        let repeat = send(reset_run_id, id).await.unwrap();
        assert_eq!(repeat, CommitResult::Duplicate, "{id}");
    }
    for id in refused {
        let error = send(reset_run_id, id).await.expect_err("the run closed");
        assert!(
            matches!(
                error.downcast_ref::<crate::KernelRejected>(),
                Some(crate::KernelRejected(tokeira_kernel::Reject::RunClosed(_)))
            ),
            "{id}: {error:#}"
        );
        // The run that took the signal from its client still knows it.
        let repeat = send(state.run_id, id).await.unwrap();
        assert_eq!(repeat, CommitResult::Duplicate, "{id}");
    }
}

/// A signal that reuses an attached start's request ID leaves that start's entry
/// alone while backlinks are recorded, so the start's retry is still answered from
/// the run and from a reset of it. v1.32.0 keeps the two IDs in two maps
/// (`service/history/workflow/mutable_state_impl.go:2584-2601, 6174-6190
/// @ v1.32.0`).
#[tokio::test]
async fn a_signal_leaves_an_attached_starts_entry_alone() {
    for started in [false, true] {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        crate::signal_backlinks::force(Some(true));
        let mut start = deletion_start_request();
        start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
        // The runtime's clock would time an older task out and flush the buffer.
        start.now = OffsetDateTime::now_utc();
        let now = start.now;
        let mut attaching = start.clone();
        attaching.run_id = RunId::new();
        attaching.run_key =
            RunKey::derive(start.namespace_id, &start.workflow_id, attaching.run_id);
        attaching.request.request_id = RequestId("attached".into());
        attaching.conflict_policy = tokeira_kernel::WorkflowIdConflictPolicy::UseExisting;
        attaching.on_conflict_options = Some(tokeira_kernel::OnConflictOptions {
            attach_request_id: true,
            ..Default::default()
        });
        let mut state = commit_command(&repo, LoadedRun::Absent, Command::Start(start), true).await;
        state = complete_commands(&repo, state, Vec::new(), true).await;
        let fork = state.last_event_id - 1;
        if started {
            state = start_task(&repo, state, true).await;
        }
        let answer = Box::pin(runtime.start_workflow_with_policy(attaching.clone()))
            .await
            .unwrap();
        assert!(matches!(answer, StartWorkflowResult::UsedExisting { .. }));
        let run = |run_id| ExecutionRef {
            namespace_id: state.namespace_id,
            workflow_id: state.workflow_id.clone(),
            run_id: Some(run_id),
        };
        let Command::Signal(request) = signal("attached", now) else {
            unreachable!()
        };
        let sent = runtime.signal_workflow(run(state.run_id), request).await;
        let CommitResult::Applied { mut new_state } = sent.unwrap() else {
            panic!("the signal is new to the run")
        };
        let entry = &new_state.request_id_infos["attached"];
        assert_eq!(entry.buffered, started);
        assert_eq!(
            entry.event_type,
            EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
        );
        if started {
            new_state = complete_commands(&repo, new_state, Vec::new(), true).await;
        }

        let new_run_id = RunId::new();
        let reset_key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
        for key in [new_state.run_key, reset_key] {
            if key == reset_key {
                Box::pin(
                    runtime.reset_workflow(run(state.run_id), reset_request(fork, new_run_id, now)),
                )
                .await
                .unwrap();
            }
            assert_eq!(signaled_events(&repo, key).await.len(), 1);
            let LoadedRun::Existing(held) = repo.load_run(key).await.unwrap() else {
                panic!("the run exists")
            };
            let entry = &held.request_id_infos["attached"];
            let event = repo
                .read_history_event(key, entry.event_id)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    event.kind,
                    HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
                ),
                "started={started}: {event:?}"
            );
            assert!(!entry.buffered);
            let retried = Box::pin(runtime.start_workflow_with_policy(attaching.clone()))
                .await
                .unwrap();
            assert!(
                matches!(
                    retried,
                    StartWorkflowResult::Deduped { run_key, started_by_request: false, .. }
                        if run_key == key
                ),
                "started={started}: {retried:?}"
            );
        }
        crate::signal_backlinks::force(None);
    }
}

fn signaled_infos(state: &WorkflowState) -> Vec<(String, i64, bool)> {
    state
        .request_id_infos
        .iter()
        .filter(|(_, info)| {
            info.event_type == tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32
        })
        .map(|(id, info)| (id.clone(), info.event_id, info.buffered))
        .collect()
}

async fn signaled_events(repo: &InMemoryStore, key: RunKey) -> Vec<(String, i64, bool)> {
    repo.read_history(key, 0, 100)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.kind {
            HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } => {
                Some((request_id, event.event_id, false))
            }
            _ => None,
        })
        .collect()
}

async fn reset_resolves_buffered_backlinks(buffered_on: bool, reset_on: bool) {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let mut state =
        commit_command(&repo, LoadedRun::Absent, Command::Start(start), buffered_on).await;
    // Completing the first task schedules the second, which a worker starts.
    state = complete_commands(&repo, state, Vec::new(), buffered_on).await;
    state = start_task(&repo, state, buffered_on).await;
    state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        signal("X", now),
        buffered_on,
    )
    .await;
    let buffered = if buffered_on {
        vec![("X".to_owned(), 0, true)]
    } else {
        Vec::new()
    };
    assert_eq!(signaled_infos(&state), buffered);
    let fork = repo
        .read_history(state.run_key, 0, 100)
        .await
        .unwrap()
        .into_iter()
        .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        .unwrap()
        .event_id;

    let new_run_id = RunId::new();
    crate::signal_backlinks::force(Some(reset_on));
    runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: state.namespace_id,
                workflow_id: state.workflow_id.clone(),
                run_id: Some(state.run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id: fork,
                new_run_id,
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "reset".into(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await
        .unwrap();
    crate::signal_backlinks::force(None);

    let new_key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    for key in [state.run_key, new_key] {
        let LoadedRun::Existing(run) = repo.load_run(key).await.unwrap() else {
            panic!("the run exists")
        };
        let events = signaled_events(&repo, key).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "X");
        // The closed run's flush resolves its backlink only while the override
        // is on; the reset run records its own events only while it is on.
        let expected = match (key == state.run_key, buffered_on, reset_on) {
            (true, true, true) | (false, _, true) => events,
            (true, true, false) => buffered.clone(),
            _ => Vec::new(),
        };
        assert_eq!(signaled_infos(&run), expected);
    }
}

// Feature: v132-lifecycle-fidelity, Property 9: a reset resolves the closed run's buffered signals
// only while the override is on
// (service/history/workflow/mutable_state_impl.go:1136-1141, 8604-8644 @ v1.32.0).
#[tokio::test]
async fn reset_resolves_the_current_runs_buffered_backlinks() {
    Box::pin(reset_resolves_buffered_backlinks(true, true)).await;
}

#[tokio::test]
async fn reset_leaves_no_backlinks_with_backlinks_off() {
    Box::pin(reset_resolves_buffered_backlinks(false, false)).await;
}

#[tokio::test]
async fn reset_with_backlinks_off_leaves_a_buffered_backlink_buffered() {
    Box::pin(reset_resolves_buffered_backlinks(true, false)).await;
}

#[tokio::test]
async fn reset_with_backlinks_on_records_no_old_buffer() {
    Box::pin(reset_resolves_buffered_backlinks(false, true)).await;
}

// Feature: v132-lifecycle-fidelity, Property 9: a flush resolves backlinks only while the override is on
// A backlink buffered with the override on keeps its buffered marker through a
// flush with it off, and a signal buffered with it off is never recorded
// (service/history/workflow/mutable_state_impl.go:1136-1141, 8621-8643 @ v1.32.0).
#[tokio::test]
async fn a_flush_resolves_buffered_backlinks_only_while_the_override_is_on() {
    for (buffered_on, flushed_on) in [(true, true), (true, false), (false, true), (false, false)] {
        let repo = InMemoryStore::default();
        let start = deletion_start_request();
        let now = start.now;
        let mut state =
            commit_command(&repo, LoadedRun::Absent, Command::Start(start), buffered_on).await;
        state = start_task(&repo, state, buffered_on).await;
        state = commit_command(
            &repo,
            LoadedRun::Existing(state),
            signal("X", now),
            buffered_on,
        )
        .await;
        let buffered = if buffered_on {
            vec![("X".to_owned(), 0, true)]
        } else {
            Vec::new()
        };
        assert_eq!(signaled_infos(&state), buffered);
        state = complete_commands(&repo, state, Vec::new(), flushed_on).await;
        let flushed = signaled_events(&repo, state.run_key).await;
        assert_eq!(flushed.len(), 1);
        let expected = match (buffered_on, flushed_on) {
            (true, true) => flushed,
            (true, false) => buffered,
            (false, _) => Vec::new(),
        };
        assert_eq!(
            signaled_infos(&state),
            expected,
            "{buffered_on} {flushed_on}"
        );
    }
}

// Feature: v132-lifecycle-fidelity, Property 9: a reset run records the signals in its own events
// (service/history/workflow/mutable_state_impl.go:6156-6190 @ v1.32.0).
#[tokio::test]
async fn reset_run_records_copied_and_reapplied_signals() {
    Box::pin(reset_run_signal_backlinks(true)).await;
}

#[tokio::test]
async fn reset_run_records_no_signals_with_backlinks_off() {
    Box::pin(reset_run_signal_backlinks(false)).await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-lifecycle-fidelity, Property 9: signal request-id infos follow the override
    // Buffered entries become real event references and are rebuilt from replayed
    // reset history (service/history/workflow/mutable_state_impl.go:6156-6186 @ v1.32.0).
    #[test]
    fn signal_backlinks_survive_buffer_flush_and_reset_replay(enabled in any::<bool>(), count in 1usize..7) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let repo = InMemoryStore::default();
            let mut start = deletion_start_request();
            start.reserved_poller_identity = Some(WorkerIdentity("worker".into()).into());
            let mut state = commit_command(&repo, LoadedRun::Absent, Command::Start(start.clone()), enabled).await;
            for index in 0..count {
                let id = format!("signal-{index}");
                let signal = SignalRequest { signal_name: "signal".into(), input: Payloads::default(), header: None, links: Vec::new(),
                    request: RequestContext { request_id: RequestId(id.clone()), ..RequestContext::unattributed(start.now) }, now: start.now };
                state = commit_command(&repo, LoadedRun::Existing(state), Command::Signal(signal), enabled).await;
                assert_eq!(state.request_id_infos.contains_key(&id), enabled);
                if enabled {
                    let entry = &state.request_id_infos[&id];
                    assert!(entry.buffered);
                    assert_eq!(entry.event_type, tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32);
                }
            }
            state = complete_commands(&repo, state, Vec::new(), enabled).await;
            let history = repo.read_history(start.run_key, 0, 100).await.unwrap();
            for event in &history {
                if let HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } = &event.kind {
                    assert_eq!(state.request_id_infos.contains_key(request_id), enabled);
                    if enabled {
                        assert_eq!(state.request_id_infos[request_id].event_id, event.event_id);
                        assert!(!state.request_id_infos[request_id].buffered);
                    }
                }
            }
            let mut replayed = BasicKernel.replay_history_prefix(ReplayContext {
                run_key: state.run_key, namespace_id: state.namespace_id, workflow_id: state.workflow_id.clone(), run_id: state.run_id,
                deployment: None, build_id: None, parent_run_key: None, parent_workflow_id: None, first_run_started_at: None,
            }, &history).unwrap();
            replayed.transition_seq = state.transition_seq;
            let pending = replayed.pending_workflow_task.as_ref().unwrap();
            let reset = WorkflowTaskFailedRequest {
                worker_version: None,
                logical_seq: pending.logical_seq, started_event_id: pending.started_event_id.unwrap_or(0),
                failure_cause: WorkflowTaskFailedCause::ResetWorkflow, failure_details: None,
                worker_identity: WorkerIdentity("history-service".into()), request: RequestContext::unattributed(start.now), now: start.now,
                reset_reapply: Vec::new(), terminate_reason: None, history_size_bytes: 0, advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            };
            let rebuilt = commit_command(&repo, LoadedRun::Existing(replayed), Command::WorkflowTaskFailed(reset), enabled).await;
            for index in 0..count {
                let id = format!("signal-{index}");
                assert_eq!(rebuilt.request_id_infos.get(&id), state.request_id_infos.get(&id));
            }
        });
    }

    // Feature: v132-lifecycle-fidelity, Property 9: the first signal event keeps a request id's backlink
    // A signal applied with a recorded request id changes nothing; only a
    // flush replaces an entry, with the flushed event id
    // (chasm/lib/workflow/workflow.go:270-304;
    // service/history/workflow/mutable_state_impl.go:8604-8644 @ v1.32.0).
    #[test]
    fn repeated_signal_request_ids_keep_the_first_event(
        steps in proptest::collection::vec((0u8..3, 0u8..3), 1..24),
        // What another request left under one of the signals' IDs.
        held in proptest::option::of(proptest::sample::select(vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
            EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
        ])),
    ) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let repo = InMemoryStore::default();
            let start = deletion_start_request();
            let now = start.now;
            let base = commit_command(&repo, LoadedRun::Absent, Command::Start(start), false).await;
            let command = signal("template", now);
            let template = BasicKernel.apply(LoadedRun::Existing(base.clone()), command.clone()).unwrap();
            let started = start_task(&repo, base.clone(), false).await;
            let buffering = BasicKernel.apply(LoadedRun::Existing(started), command.clone()).unwrap();
            let applied = template.history_events.iter()
                .find(|event| matches!(event.kind, HistoryEventKind::WorkflowExecutionSignaled { .. })).unwrap().clone();
            let waiting = buffering.next_state.buffered_events.iter()
                .find(|event| matches!(event.kind, HistoryEventKind::WorkflowExecutionSignaled { .. })).unwrap().clone();
            let named = |kind: &mut HistoryEventKind, id: u8| {
                if let HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } = kind { *request_id = format!("id-{id}"); }
            };

            let mut state = base;
            let entry = held.map(|event_type| tokeira_kernel::RequestIdInfo { event_id: 1, event_type, buffered: false });
            if let Some(entry) = &entry {
                state.request_id_infos.insert("id-0".into(), entry.clone());
            }
            // The entry of a start or update that isn't the run's own start stays.
            let kept = entry.filter(|entry| entry.event_type != EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
            let mut next_event_id = 100;
            let mut model = std::collections::BTreeMap::<String, (i64, bool)>::new();
            for (id, step) in steps {
                let recorded_as_signal = id != 0 || kept.is_none();
                let mut transition = template.clone();
                transition.history_events.clear();
                transition.next_state = state.clone();
                let key = format!("id-{id}");
                match step {
                    // A signal applied with nothing buffered.
                    0 if state.buffered_events.is_empty() => {
                        let mut event = applied.clone();
                        event.event_id = next_event_id;
                        named(&mut event.kind, id);
                        transition.history_events.push(event);
                        if recorded_as_signal {
                            model.entry(key).or_insert((next_event_id, false));
                        }
                        next_event_id += 1;
                    }
                    // A flush of every buffered signal, in order.
                    2 => {
                        for buffered in transition.next_state.buffered_events.drain(..) {
                            let mut event = applied.clone();
                            event.event_id = next_event_id;
                            event.kind = buffered.kind;
                            if let HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } = &event.kind
                                && let Some(entry) = model.get_mut(request_id) {
                                *entry = (next_event_id, false);
                            }
                            transition.history_events.push(event);
                            next_event_id += 1;
                        }
                    }
                    // A signal held while a task is started.
                    _ => {
                        let mut event = waiting.clone();
                        named(&mut event.kind, id);
                        transition.next_state.buffered_events.push(event);
                        if recorded_as_signal {
                            model.entry(key).or_insert((0, true));
                        }
                    }
                }
                crate::signal_backlinks::record_with_mode(&repo, &LoadedRun::Existing(state), &command, &mut transition, true).await.unwrap();
                state = transition.next_state;
                let recorded: std::collections::BTreeMap<_, _> = signaled_infos(&state).into_iter()
                    .map(|(id, event_id, buffered)| (id, (event_id, buffered))).collect();
                assert_eq!(recorded, model);
                if let Some(kept) = &kept {
                    assert_eq!(&state.request_id_infos["id-0"], kept);
                }
            }
        });
    }

    // Feature: v132-lifecycle-fidelity, Property 1: chain head propagates to every start-path outcome
    // The oracle is event 1 of an independently resolved run, including inherited
    // and reset-shaped starts (service/history/api/startworkflow/api.go:333-359, 736-762 @ v1.32.0).
    #[test]
    fn resolved_lineage_reaches_all_start_outcomes(chain in any::<u128>(), kind in 0u8..5, start_id in "[a-z]{1,20}") {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let repo = Arc::new(InMemoryStore::default());
            let runtime = deletion_runtime(repo.clone());
            let mut start = deletion_start_request();
            start.request.request_id = RequestId(start_id.clone());
            start.now = OffsetDateTime::now_utc();
            if kind != 0 {
                start.first_execution_run_id = Some(RunId(uuid::Uuid::from_u128(chain)));
                start.continued_execution_run_id = Some(RunId::new());
                start.initiator = match kind {
                    1 => Some(tokeira_kernel::ContinueAsNewInitiator::Retry),
                    2 => Some(tokeira_kernel::ContinueAsNewInitiator::CronSchedule),
                    3 => Some(tokeira_kernel::ContinueAsNewInitiator::Workflow),
                    _ => None,
                };
                if kind == 4 { start.original_execution_run_id = Some(RunId::new()); }
            }
            let created = runtime.start_workflow_with_policy(start.clone()).await.unwrap();
            let history = repo.read_history(start.run_key, 0, 1).await.unwrap();
            let expected = match history[0].kind {
                HistoryEventKind::WorkflowExecutionStartedV2 { first_execution_run_id, .. } => first_execution_run_id.unwrap_or(start.run_id),
                _ => panic!("event 1 must be a start"),
            };
            assert!(matches!(created, StartWorkflowResult::Started { first_execution_run_id, .. } if first_execution_run_id == expected));
            let dedup = runtime.start_workflow_with_policy(start.clone()).await.unwrap();
            assert!(matches!(dedup, StartWorkflowResult::Deduped { first_execution_run_id, .. } if first_execution_run_id == expected));
            let mut another = start.clone();
            another.run_key = RunKey::new();
            another.run_id = RunId::new();
            another.first_execution_run_id = None;
            another.request.request_id = RequestId(format!("another-{start_id}"));
            let rejected = runtime.start_workflow_with_policy(another.clone()).await.unwrap();
            assert!(matches!(rejected, StartWorkflowResult::Rejected { run_id, first_execution_run_id, start_request_id, .. }
                if run_id == start.run_id && first_execution_run_id == expected && start_request_id == start_id));
            another.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
            let used = runtime.start_workflow_with_policy(another.clone()).await.unwrap();
            assert!(matches!(used, StartWorkflowResult::UsedExisting { first_execution_run_id, .. } if first_execution_run_id == expected));
            let signaled = runtime.signal_with_start_workflow(signal_start(&another)).await.unwrap();
            assert!(matches!(signaled, SignalWithStartResult::Signaled { first_execution_run_id, .. } if first_execution_run_id == expected));
            let multi = runtime.execute_multi_operation(another.clone(), tokeira_kernel::AdmittedUpdateRequest::new("update".to_string(), "handler".to_string(), Payloads::default()),
                RequestContext::unattributed(start.now), Duration::seconds(1), UpdateWaitPolicy::Admitted, 0,
                false).await.unwrap();
            assert_eq!(multi.run_id, start.run_id);
            assert_eq!(multi.first_execution_run_id, expected);
            assert!(!multi.started);
            assert!(!multi.update_already_completed);
            assert_eq!(multi.execution_status, ExecutionStatus::Running);
        });
    }

    // Feature: v132-lifecycle-fidelity, Property 4: update-with-start re-executes once on a closing abort
    // Only an update-only closing abort is retried, once; started and unrelated
    // failures remain single attempts (service/history/api/multioperation/api.go:126-180 @ v1.32.0).
    #[test]
    fn update_with_start_retry_is_bounded(first in 0u8..4, second in 0u8..4) {
        let calls = Cell::new(0);
        let result = tokio::runtime::Runtime::new().unwrap().block_on(retry_closing_update(|| {
            let outcome = if calls.get() == 0 { first } else { second };
            calls.set(calls.get() + 1);
            ready(match outcome {
                0 => Ok(42),
                1 | 2 => Err(MultiOperationError::UpdateFailed {
                    started: outcome == 2, source: crate::UpdateAbortedByClosingWorkflow.into(),
                }.into()),
                _ => Err(anyhow!("unrelated error")),
            })
        }));
        prop_assert_eq!(calls.get(), if first == 1 { 2 } else { 1 });
        if first == 1 && second == 1 {
            let error = result.unwrap_err();
            let Some(MultiOperationError::UpdateFailed { started, source }) = error.downcast_ref() else { panic!("typed failure") };
            prop_assert!(!started);
            prop_assert!(source.is::<crate::UpdateWithStartRetryExhausted>());
        } else {
            prop_assert_eq!(result.is_ok(), if first == 1 { second == 0 } else { first == 0 });
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 7: signal links are unconditional and idempotent
    // Retrying a signal-with-start on the created run must not add another event
    // (service/history/api/signalwithstartworkflow/api.go:96-104; service/history/api/signalworkflow/api.go:93-122 @ v1.32.0).
    #[test]
    fn signal_with_start_retry_preserves_history(id in "[a-z]{1,32}") {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let repo = Arc::new(InMemoryStore::default());
            let runtime = deletion_runtime(repo.clone());
            let mut request = signal_start(&deletion_start_request());
            request.request.request_id = RequestId(id);
            request.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
            assert!(matches!(runtime.signal_with_start_workflow_for_client(request.clone()).await.unwrap(),
                SignalWithStartResult::Started { run_id, .. } if run_id == request.run_id));
            let before = repo.read_history(request.run_key, 0, 100).await.unwrap();
            assert!(matches!(runtime.signal_with_start_workflow_for_client(request.clone()).await.unwrap(),
                SignalWithStartResult::Signaled { run_id, .. } if run_id == request.run_id));
            let after = repo.read_history(request.run_key, 0, 100).await.unwrap();
            assert_eq!(before, after);
        });
    }
}

#[tokio::test]
async fn signal_with_start_history_rejects_fail_even_with_the_same_request_id() {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut request = signal_start(&deletion_start_request());
    request.request.request_id = RequestId("same-id".into());
    request.conflict_policy = WorkflowIdConflictPolicy::Fail;
    let first = request.run_id;
    let key = request.run_key;
    runtime
        .signal_with_start_workflow(request.clone())
        .await
        .unwrap();
    let before = repo.read_history(key, 0, 100).await.unwrap();
    request.run_id = RunId::new();
    request.run_key = RunKey::derive(request.namespace_id, &request.workflow_id, request.run_id);
    assert!(
        matches!(runtime.signal_with_start_workflow(request).await.unwrap(),
        SignalWithStartResult::Rejected { run_id, reason: StartRejectReason::ConflictPolicyFail, .. } if run_id == first)
    );
    assert_eq!(before, repo.read_history(key, 0, 100).await.unwrap());
}

/// A start is deduplicated against a request ID that an earlier start attached
/// to the run, while the run is open and after it closes: it is answered as
/// not started, with the run's status, before any conflict or reuse policy.
/// Update-with-start's start is deduplicated the same way, which leaves its
/// update without a run, unless USE_EXISTING lets the running workflow take
/// the update (`service/history/api/startworkflow/api.go:338-359`;
/// `service/history/api/multioperation/api.go:207-223, 344-367 @ v1.32.0`).
#[tokio::test]
async fn a_start_is_deduplicated_against_an_attached_request_id() {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut first = deletion_start_request();
    first.now = OffsetDateTime::now_utc();
    runtime
        .start_workflow_with_policy(first.clone())
        .await
        .unwrap();

    let again = |request_id: &str, conflict_policy: WorkflowIdConflictPolicy| {
        let mut start = first.clone();
        start.run_key = RunKey::new();
        start.run_id = RunId::new();
        start.request.request_id = RequestId(request_id.to_string());
        start.conflict_policy = conflict_policy;
        start
    };
    let mut attach = again("attached", WorkflowIdConflictPolicy::UseExisting);
    attach.on_conflict_options = Some(tokeira_kernel::OnConflictOptions {
        attach_request_id: true,
        attach_completion_callbacks: false,
        attach_links: false,
    });
    assert!(matches!(
        runtime.start_workflow_with_policy(attach).await.unwrap(),
        StartWorkflowResult::UsedExisting { .. }
    ));

    let deduped = |execution_status| StartWorkflowResult::Deduped {
        run_key: first.run_key,
        run_id: first.run_id,
        first_execution_run_id: first.run_id,
        execution_status,
        started_by_request: false,
        eager_workflow_task: None,
    };
    for conflict_policy in [
        WorkflowIdConflictPolicy::Fail,
        WorkflowIdConflictPolicy::UseExisting,
        WorkflowIdConflictPolicy::TerminateExisting,
    ] {
        assert_eq!(
            runtime
                .start_workflow_with_policy(again("attached", conflict_policy))
                .await
                .unwrap(),
            deduped(ExecutionStatus::Running)
        );
    }
    // An ID the run does not record meets the conflict policy.
    assert!(matches!(
        runtime
            .start_workflow_with_policy(again("unrecorded", WorkflowIdConflictPolicy::Fail))
            .await
            .unwrap(),
        StartWorkflowResult::Rejected { .. }
    ));

    let update_with_start = |conflict_policy| {
        runtime.execute_multi_operation(
            again("attached", conflict_policy),
            tokeira_kernel::AdmittedUpdateRequest::new("update", "handler", Payloads::default()),
            RequestContext::unattributed(first.now),
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
    };
    let refused = update_with_start(WorkflowIdConflictPolicy::Fail)
        .await
        .unwrap_err();
    assert!(matches!(
        refused.downcast_ref::<MultiOperationError>(),
        Some(MultiOperationError::StartDeduped)
    ));
    let attached = update_with_start(WorkflowIdConflictPolicy::UseExisting)
        .await
        .unwrap();
    assert_eq!(attached.run_id, first.run_id);
    assert!(!attached.started);

    let terminated = runtime
        .terminate_workflow(
            ExecutionRef {
                namespace_id: first.namespace_id,
                workflow_id: first.workflow_id.clone(),
                run_id: None,
            },
            TerminateRequest {
                first_execution_run_id: None,
                reason: "closed".to_string(),
                details: None,
                identity: "test".to_string(),
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("terminate".to_string()),
                    ..RequestContext::unattributed(first.now)
                },
                now: first.now,
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(terminated, CommitResult::Applied { .. }),
        "{terminated:?}"
    );
    assert_eq!(
        runtime
            .start_workflow_with_policy(again("attached", WorkflowIdConflictPolicy::Fail))
            .await
            .unwrap(),
        deduped(ExecutionStatus::Terminated)
    );
    let refused = update_with_start(WorkflowIdConflictPolicy::UseExisting)
        .await
        .unwrap_err();
    assert!(matches!(
        refused.downcast_ref::<MultiOperationError>(),
        Some(MultiOperationError::StartDeduped)
    ));
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 26: start deduplication follows the recorded entry
    // A start's request ID is looked up among every ID the run records except
    // its signals': an entry of the start event's type makes the call a retry
    // of the start, and any other entry answers it as not started, even for the
    // ID that started the run once an update has reused it and replaced its
    // entry (startworkflow/api.go:338-359; mutable_state_impl.go:2584-2601
    // @ v1.32.0). A signal's entry stands aside for the start event's ID.
    // Signal-with-start recognises only the run it is itself creating, by that
    // run's start request ID.
    #[test]
    fn start_deduplication_reads_every_recorded_request_id(
        recorded in proptest::collection::btree_map(
            "[a-d]",
            prop_oneof![Just(26i32), Just(41), Just(47), Just(55)],
            0..4,
        ),
        start_id in "[a-e]",
        probe in "[a-f]?",
        dedupe in 0u8..3,
    ) {
        let mut start = deletion_start_request();
        start.request.request_id = RequestId(start_id.clone());
        let mut state = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap()
            .next_state;
        for (id, event_type) in &recorded {
            state.request_id_infos.insert(
                id.clone(),
                tokeira_kernel::RequestIdInfo { event_id: 5, event_type: *event_type, buffered: false },
            );
        }
        let dedupe_run = match dedupe {
            0 => None,
            1 => Some(state.run_key),
            _ => Some(RunKey::new()),
        };
        let entry = recorded.get(&probe).filter(|event_type| **event_type != 26);
        let expected = if probe.is_empty() || dedupe == 2 {
            None
        } else if dedupe == 0 && entry.is_some() {
            Some(false)
        } else if probe == start_id {
            Some(true)
        } else {
            None
        };
        prop_assert_eq!(
            super::lifecycle::recorded_request(&state, &start_id, &probe, dedupe_run),
            expected
        );
    }
}

fn continue_as_new_command(start: &StartRequest, new_run_id: RunId) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        new_run_id,
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: Payloads::default(),
        memo: Default::default(),
        search_attributes: Default::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: None,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

/// Close `state` with a continue-as-new and start its successor, committed
/// together as the lane commits them.
async fn continue_as_new(
    repo: &InMemoryStore,
    mut state: WorkflowState,
    start: &StartRequest,
) -> WorkflowState {
    if state
        .pending_workflow_task
        .as_ref()
        .is_some_and(|pending| pending.started_event_id.is_none())
    {
        state = start_task(repo, state, false).await;
    }
    let new_run_id = RunId::new();
    let closing = BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            completion(&state, vec![continue_as_new_command(start, new_run_id)]),
        )
        .unwrap();
    let mut successor_start = start.clone();
    successor_start.run_id = new_run_id;
    successor_start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, new_run_id);
    successor_start.request.request_id = RequestId(format!("start-{}", new_run_id.0));
    let successor = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(successor_start))
        .unwrap();
    let result = repo
        .commit_transition_pair(
            state.run_key,
            closing,
            successor.next_state.run_key,
            successor,
            tokeira_storage::WriteFence::Unfenced,
        )
        .await
        .unwrap();
    let tokeira_storage::PairCommitResult::Applied {
        successor_state, ..
    } = result
    else {
        panic!("pair commit: {result:?}")
    };
    successor_state
}

fn change_priority(priority_key: i32, now: OffsetDateTime) -> Command {
    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        priority: FieldChange::Set(
            Priority {
                priority_key,
                fairness_key: String::new(),
                fairness_weight: 0.0,
            }
            .into(),
        ),
        versioning_override: VersioningOverrideChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        completion_callback_limit: None,
        request: RequestContext {
            request_id: RequestId(format!("priority-{priority_key}")),
            ..RequestContext::unattributed(now)
        },
        now,
    })
}

async fn reset_excluding_all(
    repo: &Arc<InMemoryStore>,
    base: &StartRequest,
    fork_event_id: i64,
) -> WorkflowState {
    let runtime = deletion_runtime(repo.clone());
    let result = runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: base.namespace_id,
                workflow_id: base.workflow_id.clone(),
                run_id: Some(base.run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id,
                new_run_id: RunId::new(),
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: true,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "reset".into(),
                request: RequestContext::unattributed(base.now),
                now: base.now,
            },
        )
        .await
        .unwrap();
    let LoadedRun::Existing(state) = repo.load_run(result.successor_run_key).await.unwrap() else {
        panic!("missing reset run")
    };
    state
}

#[tokio::test]
async fn exclude_all_alone_filters_signals_and_updates_flushed_by_reset() {
    let repo = Arc::new(InMemoryStore::default());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let state = commit_command(
        &repo,
        LoadedRun::Absent,
        Command::Start(start.clone()),
        false,
    )
    .await;
    let state = complete_commands(&repo, state, Vec::new(), false).await;
    let fork = state.last_event_id - 1;
    let mut state = start_task(&repo, state, false).await;
    state.buffered_events.push(tokeira_kernel::BufferedEvent {
        admitted_at: start.now,
        principal: None,
        kind: HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request: tokeira_kernel::AdmittedUpdateRequest::new(
                "excluded",
                "set",
                Payloads::default(),
            ),
            origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
        },
    });
    let state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        signal("flushed", start.now),
        false,
    )
    .await;
    assert_eq!(state.buffered_events.len(), 2);
    let reset = Box::pin(reset_excluding_all(&repo, &start, fork)).await;
    let flushed = repo
        .read_history_to_end(state.run_key, state.last_event_id)
        .await
        .unwrap();
    assert!(flushed.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    )));
    assert!(flushed.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. }
    )));
    let history = repo.read_history_to_end(reset.run_key, 0).await.unwrap();
    assert!(!history.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
            | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. }
    )));
}

async fn pending_for_reset() -> (
    Arc<InMemoryStore>,
    StartRequest,
    WorkflowState,
    i64,
    Command,
) {
    let repo = Arc::new(InMemoryStore::default());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let child = WorkflowId("holder".into());
    let state = commit_command(
        &repo,
        LoadedRun::Absent,
        Command::Start(start.clone()),
        false,
    )
    .await;
    let initiate = WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        child_workflow_id: child.clone(),
        namespace_id: start.namespace_id,
        namespace: None,
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        memo: Default::default(),
        search_attributes: Default::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: ParentClosePolicy::Terminate,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        versioning_override: None,
        priority: None,
    };
    let state = complete_commands(&repo, state, vec![initiate], false).await;
    let initiated = state
        .children
        .values()
        .find(|entry| entry.child_workflow_id == child)
        .unwrap()
        .initiated_event_id;
    let confirmed = Command::ChildStartConfirmed(ChildStartConfirmedRequest {
        child_workflow_id: child.clone(),
        initiated_event_id: initiated,
        result: ChildStartResult::Started {
            child_run_id: RunId::new(),
            workflow_type: start.workflow_type.clone(),
        },
        now,
    });
    (repo, start, state, initiated, confirmed)
}

#[tokio::test]
async fn reset_excluding_started_refuses_buffered_outcome_atomically() {
    let (repo, start, state, _, confirmed) = pending_for_reset().await;
    let now = start.now;
    let state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        signal("schedule", now),
        false,
    )
    .await;
    let state = complete_commands(&repo, state, Vec::new(), false).await;
    let fork_event_id = state.last_event_id - 1;
    let state = commit_command(&repo, LoadedRun::Existing(state), confirmed, false).await;
    let state = start_task(&repo, state, false).await;
    let state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        Command::ChildResolved(ChildResolvedRequest {
            child_workflow_id: WorkflowId("holder".into()),
            resolved_run_id: None,
            resolution: ChildResolution::Completed {
                result: Payloads::default(),
            },
            now,
        }),
        false,
    )
    .await;
    assert_eq!(state.buffered_events.len(), 1);
    let execution = ExecutionRef {
        namespace_id: start.namespace_id,
        workflow_id: start.workflow_id,
        run_id: Some(start.run_id),
    };
    let mut request = tokeira_kernel::ResetRequest {
        fork_event_id,
        new_run_id: RunId::new(),
        reapply_exclude_signal: false,
        reapply_exclude_update: false,
        reapply_exclude_nexus: false,
        reapply_exclude_all: false,
        post_reset_versioning_overrides: Vec::new(),
        expected_current_run_key: None,
        reason: "excluded start".into(),
        request: RequestContext::unattributed(now),
        now,
    };
    let faults = Arc::new(Repo::with_inner(repo.as_ref().clone()));
    let runtime = TokeiraRuntime::new(
        faults.clone(),
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    runtime.ready().await.unwrap();
    let initial = repo.snapshot().await.unwrap();
    *faults.fail.lock().unwrap() = Some(Point::Prepared);
    let interrupted = Box::pin(runtime.reset_workflow(execution.clone(), request.clone()))
        .await
        .unwrap_err();
    assert_eq!(interrupted.to_string(), "injected Prepared failure");
    let target = RunKey::derive(
        execution.namespace_id,
        &execution.workflow_id,
        request.new_run_id,
    );
    assert_eq!(repo.load_run(target).await.unwrap(), LoadedRun::Absent);
    let before = repo.snapshot().await.unwrap();
    assert!(
        initial != before,
        "the interrupted preparation must be durable"
    );

    request.new_run_id = RunId::new();
    request.reapply_exclude_all = true;
    let result = Box::pin(runtime.reset_workflow(execution, request)).await;
    let error = result.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<crate::KernelRejected>(),
            Some(crate::KernelRejected(
                tokeira_kernel::Reject::InconsistentResetChild("completed")
            ))
        ),
        "{error:#}"
    );
    assert_eq!(repo.snapshot().await.unwrap(), before);
}

#[tokio::test]
async fn reset_excluding_all_keeps_buffered_child_completion_and_options_when_base_is_current() {
    let (repo, start, state, initiated, confirmed) = pending_for_reset().await;
    let child = WorkflowId("holder".into());
    let now = start.now;
    let state = commit_command(&repo, LoadedRun::Existing(state), confirmed, false).await;
    let state = complete_commands(&repo, state, Vec::new(), false).await;
    let fork = state.last_event_id - 1;
    let state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        change_priority(2, now),
        false,
    )
    .await;
    let mut state = start_task(&repo, state, false).await;
    let completed = Command::ChildResolved(ChildResolvedRequest {
        child_workflow_id: child,
        resolved_run_id: None,
        resolution: ChildResolution::Completed {
            result: Payloads::default(),
        },
        now,
    });
    for command in [completed, signal("excluded", now), change_priority(3, now)] {
        state = commit_command(&repo, LoadedRun::Existing(state), command, false).await;
    }
    assert_eq!(state.buffered_events.len(), 3);

    let reset = Box::pin(reset_excluding_all(&repo, &start, fork)).await;
    assert!(reset.children.is_empty());
    assert_eq!(reset.priority.as_ref().unwrap().priority_key, 3);
    let suffix = repo
        .read_history_to_end(reset.run_key, fork - 1)
        .await
        .unwrap();
    let kinds: Vec<_> = suffix.iter().map(|event| &event.kind).collect();
    // The flush puts child outcomes after options even when they arrived first
    // (service/history/historybuilder/event_store.go:461-491 @ v1.32.0).
    assert!(
        matches!(
            kinds.as_slice(),
            [
                HistoryEventKind::WorkflowTaskFailed { .. },
                HistoryEventKind::WorkflowExecutionOptionsUpdated { .. },
                HistoryEventKind::ChildWorkflowExecutionCompleted { initiated_event_id, .. },
                HistoryEventKind::WorkflowTaskScheduled { .. }
            ] if *initiated_event_id == initiated
        ),
        "{kinds:?}"
    );
}

#[tokio::test]
async fn reset_excluding_all_skips_later_runs_and_their_termination_batches() {
    let repo = Arc::new(InMemoryStore::default());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let state = commit_command(
        &repo,
        LoadedRun::Absent,
        Command::Start(start.clone()),
        false,
    )
    .await;
    let state = complete_commands(&repo, state, Vec::new(), false).await;
    let fork = state.last_event_id - 1;
    let state = commit_command(
        &repo,
        LoadedRun::Existing(state),
        change_priority(2, start.now),
        false,
    )
    .await;
    let middle = continue_as_new(&repo, state, &start).await;
    let middle_key = middle.run_key;
    let current = continue_as_new(&repo, middle, &start).await;
    let current = start_task(&repo, current, false).await;
    let current = commit_command(
        &repo,
        LoadedRun::Existing(current),
        change_priority(3, start.now),
        false,
    )
    .await;
    assert_eq!(current.buffered_events.len(), 1);

    let probe = ReadProbe::start(middle_key, "exclude-all");
    let reset = Box::pin(reset_excluding_all(&repo, &start, fork)).await;
    assert!(probe.report().counts.is_empty());
    assert!(reset.priority.is_none());
    let suffix = repo
        .read_history_to_end(reset.run_key, fork - 1)
        .await
        .unwrap();
    assert_eq!(suffix.len(), 2);
    assert!(matches!(
        suffix[0].kind,
        HistoryEventKind::WorkflowTaskFailed { .. }
    ));
    assert!(matches!(
        suffix[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    let flushed = repo
        .read_history_to_end(current.run_key, current.last_event_id)
        .await
        .unwrap();
    assert!(flushed.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
    )));
}

/// Run a continue-as-new chain whose runs receive `signals[i]` signals after
/// their first workflow task, delete the run at `deleted`, reset the run at
/// `base` to that first task and check the linkage and the reapplied signals.
async fn reset_linkage_and_chain_reapply(
    signals: Vec<usize>,
    base: usize,
    deleted: Option<usize>,
) -> Result<(), TestCaseError> {
    let repo = Arc::new(InMemoryStore::default());
    let runtime = deletion_runtime(repo.clone());
    let mut start = deletion_start_request();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let now = start.now;
    let mut runs = Vec::new();
    let mut forks = Vec::new();
    let mut state = commit_command(
        &repo,
        LoadedRun::Absent,
        Command::Start(start.clone()),
        false,
    )
    .await;
    for (index, count) in signals.iter().enumerate() {
        state = complete_commands(&repo, state, Vec::new(), false).await;
        forks.push(state.last_event_id - 1);
        for signal_index in 0..*count {
            let id = format!("run-{index}-signal-{signal_index}");
            state =
                commit_command(&repo, LoadedRun::Existing(state), signal(&id, now), false).await;
        }
        runs.push(state.clone());
        if index + 1 < signals.len() {
            state = continue_as_new(&repo, state, &start).await;
        }
    }
    let fork_kind = repo
        .read_history(runs[base].run_key, forks[base] - 1, 1)
        .await
        .unwrap()
        .into_iter()
        .next()
        .map(|event| event.kind);
    prop_assert!(
        matches!(
            fork_kind,
            Some(HistoryEventKind::WorkflowTaskCompleted { .. })
        ),
        "fork {:?}",
        fork_kind
    );
    if let Some(deleted) = deleted {
        let key = runs[deleted].run_key;
        runtime
            .delete_workflow(
                key,
                DeleteWorkflowRequest {
                    request: RequestContext::unattributed(now),
                    now,
                    purge_inline: true,
                },
            )
            .await
            .unwrap();
        prop_assert!(matches!(
            repo.load_run(key).await.unwrap(),
            LoadedRun::Absent
        ));
    }

    let new_run_id = RunId::new();
    runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: start.namespace_id,
                workflow_id: start.workflow_id.clone(),
                run_id: Some(runs[base].run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id: forks[base],
                new_run_id,
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_versioning_overrides: Vec::new(),
                expected_current_run_key: None,
                reason: "reset".into(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await
        .unwrap();

    let reset_key = RunKey::derive(start.namespace_id, &start.workflow_id, new_run_id);
    let LoadedRun::Existing(base_state) = repo.load_run(runs[base].run_key).await.unwrap() else {
        panic!("the base run survives")
    };
    prop_assert_eq!(base_state.reset_run_id, Some(new_run_id));
    // The new run is current, so the workflow id alone resolves it, even
    // where the current run had been deleted.
    prop_assert_eq!(
        repo.find_latest_run(start.namespace_id, &start.workflow_id)
            .await
            .unwrap(),
        Some(reset_key)
    );
    prop_assert_eq!(
        repo.resolve_execution(&ExecutionRef {
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: None,
        })
        .await
        .unwrap(),
        Some(reset_key)
    );
    let reapplied: Vec<_> = repo
        .read_history_to_end(reset_key, 0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.kind {
            HistoryEventKind::WorkflowExecutionSignaled { request_id, .. } => Some(request_id),
            _ => None,
        })
        .collect();
    let surviving = deleted.unwrap_or(signals.len());
    let expected: Vec<_> = (base..surviving)
        .flat_map(|index| {
            (0..signals[index])
                .map(move |signal_index| format!("run-{index}-signal-{signal_index}"))
        })
        .collect();
    prop_assert_eq!(reapplied, expected);
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    // Feature: v132-lifecycle-fidelity, Property 19: reset linkage and chain reapply
    // The base names the reset run, the new run is current, and the reset run
    // replays the signals of the base after the reset point and of every later
    // surviving run in order, stopping at a deleted run
    // (service/history/ndc/workflow_resetter.go:713-812 @ v1.32.0).
    #[test]
    fn reset_links_the_base_and_reapplies_the_surviving_chain(
        signals in prop::collection::vec(0usize..3, 1..5),
        base_pick in any::<prop::sample::Index>(),
        deleted_pick in any::<Option<prop::sample::Index>>(),
    ) {
        let base = base_pick.index(signals.len());
        // Only a run after the base can be deleted; the base must survive.
        let deleted = deleted_pick
            .filter(|_| base + 1 < signals.len())
            .map(|pick| base + 1 + pick.index(signals.len() - base - 1));
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(Box::pin(reset_linkage_and_chain_reapply(signals, base, deleted)))?;
    }
}
