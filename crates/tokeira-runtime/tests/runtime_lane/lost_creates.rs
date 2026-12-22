//! A signal-with-start whose create the store refuses in favour of another run.
//!
//! The winner is committed straight to the store between the caller's policy
//! check and its create, so the caller's lane never has to run it.

use super::*;
use tokeira_kernel::{
    AdmittedUpdateRequest, BasicKernel, Command, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    FieldChange, Kernel, RequestIdInfo, SignalWithStartRequest, StartWorkflowTaskRequest,
    TerminateRequest, UpdateExecutionOptionsRequest, UpdateProtocolBody, VersioningOverrideChange,
    WorkflowIdReusePolicy,
};
use tokeira_runtime::{SignalWithStartResult, StartRejectReason};
use tokeira_types::{ShardEpoch, WorkflowTaskToken};

/// The request ID of the call that loses its create.
const ID: &str = "signal-with-start";

/// How the winning run holds [`ID`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Holding {
    Start,
    SignalWithStart,
    Attached,
    Update,
    Signal,
    Nothing,
}

/// A run and its whole history.
type Image = (WorkflowState, Vec<HistoryEvent>);

async fn image(store: &InMemoryStore, key: RunKey) -> Result<Image> {
    Ok((
        existing(store, key).await?,
        store.read_history(key, 0, 100).await?,
    ))
}

async fn commit(store: &InMemoryStore, loaded: LoadedRun, command: Command) -> Result<LoadedRun> {
    let mut transition = BasicKernel
        .apply(loaded, command.clone())
        .expect("the winner's command must apply");
    if let Command::Signal(signal) = &command {
        // As a build that records signal backlinks keeps it, in the map that
        // also holds the start's and the updates' IDs.
        transition.next_state.request_id_infos.insert(
            signal.request.request_id.0.clone(),
            RequestIdInfo {
                event_id: transition.next_state.last_event_id,
                event_type: EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
                buffered: false,
            },
        );
    }
    let key = transition.next_state.run_key;
    let result = store
        .commit_transition(key, transition, WriteFence::Unfenced)
        .await?;
    Ok(LoadedRun::Existing(applied_state(&result)))
}

fn attach(now: OffsetDateTime) -> Command {
    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        priority: FieldChange::Unchanged,
        versioning_override: VersioningOverrideChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: Some(ID.into()),
        completion_callback_limit: None,
        request: RequestContext {
            request_id: RequestId("attach".into()),
            ..RequestContext::unattributed(now)
        },
        now,
    })
}

fn start_task(run: &LoadedRun, now: OffsetDateTime) -> Command {
    let LoadedRun::Existing(state) = run else {
        panic!("the winner has started")
    };
    Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
        worker_version: None,
        logical_seq: state
            .pending_workflow_task
            .as_ref()
            .expect("the winner has a workflow task")
            .logical_seq,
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
    })
}

fn accept_update(run: &LoadedRun, now: OffsetDateTime) -> Command {
    let LoadedRun::Existing(state) = run else {
        panic!("the winner has started")
    };
    let pending = state
        .pending_workflow_task
        .as_ref()
        .expect("the winner has a workflow task");
    Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending
                .started_event_id
                .expect("the workflow task has started"),
            attempt: pending.attempt,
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
        commands: vec![WorkflowCommand::ProtocolMessage {
            message_id: "accept".into(),
            body: UpdateProtocolBody::Accepted {
                update_id: "update".into(),
                accepted_request: Some(AdmittedUpdateRequest {
                    request_id: ID.into(),
                    ..AdmittedUpdateRequest::new("update", "handler", Payloads::default())
                }),
                sequencing_event_id: 1,
            },
        }],
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(now),
        now,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    })
}

fn terminate(now: OffsetDateTime) -> Command {
    Command::Terminate(TerminateRequest {
        first_execution_run_id: None,
        reason: "closed".into(),
        details: None,
        identity: "client".into(),
        links: Vec::new(),
        request: RequestContext {
            request_id: RequestId("terminate".into()),
            ..RequestContext::unattributed(now)
        },
        now,
    })
}

/// Start the run that beats `loser`, holding [`ID`] as `holding` says.
async fn commit_winner(
    store: InMemoryStore,
    loser: SignalWithStartRequest,
    run_id: RunId,
    first: Option<RunId>,
    holding: Holding,
) -> Result<()> {
    let now = loser.now;
    let run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, run_id);
    let command = if holding == Holding::SignalWithStart {
        let mut start = loser;
        start.run_id = run_id;
        start.run_key = run_key;
        start.first_execution_run_id = first;
        Command::SignalWithStart(start)
    } else {
        let id = if holding == Holding::Start {
            ID
        } else {
            "winner"
        };
        let mut start = start_request(loser.namespace_id, loser.workflow_id, id);
        start.run_id = run_id;
        start.run_key = run_key;
        start.first_execution_run_id = first;
        start.now = now;
        Command::Start(start)
    };
    let mut run = commit(&store, LoadedRun::Absent, command).await?;
    match holding {
        Holding::Start | Holding::SignalWithStart | Holding::Nothing => {}
        Holding::Attached => {
            commit(&store, run, attach(now)).await?;
        }
        Holding::Update => {
            let task = start_task(&run, now);
            run = commit(&store, run, task).await?;
            let accepted = accept_update(&run, now);
            commit(&store, run, accepted).await?;
        }
        Holding::Signal => {
            let mut signal = super::super::signal_request(ID);
            signal.now = now;
            commit(&store, run, Command::Signal(signal)).await?;
        }
    }
    Ok(())
}

/// What the losing call answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// The winner's run and first run, as not started.
    Winner,
    /// Its own new run.
    Started,
    Refused(StartRejectReason),
}

/// A winner that records the ID as its start's, an attached start's or an
/// update's answers the call under every policy, open or closed, with its first
/// run ID and no signal. Any other winner meets the policies
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305`;
/// `service/history/handler.go:1014-1042 @ v1.32.0`).
fn expected(
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
    holding: Holding,
    closes: bool,
) -> Answer {
    match (holding, closes) {
        (Holding::Start | Holding::SignalWithStart | Holding::Attached | Holding::Update, _) => {
            Answer::Winner
        }
        (Holding::Signal | Holding::Nothing, true) => match reuse {
            WorkflowIdReusePolicy::RejectDuplicate => {
                Answer::Refused(StartRejectReason::ReuseRejectDuplicate)
            }
            _ => Answer::Started,
        },
        (Holding::Signal | Holding::Nothing, false) => match conflict {
            WorkflowIdConflictPolicy::Fail => {
                Answer::Refused(StartRejectReason::ConflictPolicyFail)
            }
            WorkflowIdConflictPolicy::TerminateExisting => Answer::Started,
            _ => Answer::Winner,
        },
    }
}

/// The call that loses its creates.
fn losing_call(
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
) -> SignalWithStartRequest {
    let mut loser = super::super::signal_with_start_request(
        NamespaceId::new(),
        WorkflowId("lost-create".into()),
        ID,
    );
    loser.run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, loser.run_id);
    loser.conflict_policy = conflict;
    loser.reuse_policy = reuse;
    loser
}

async fn lose_create(
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
    holding: Holding,
    closes: bool,
    chained: bool,
) -> Result<()> {
    let case = format!("{conflict:?} {reuse:?} {holding:?} closes={closes} chained={chained}");
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let loser = losing_call(conflict, reuse);

    let run_id = RunId::new();
    let run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, run_id);
    let first = chained.then(RunId::new);
    let store = repo.inner.clone();
    let now = loser.now;
    let (seen, winner) = oneshot::channel();
    repo.lose_next_create(
        commit_winner(repo.inner.clone(), loser.clone(), run_id, first, holding),
        async move {
            if closes {
                let run = store.load_run(run_key).await?;
                commit(&store, run, terminate(now)).await?;
            }
            let _ = seen.send(image(&store, run_key).await?);
            Ok(())
        },
    );
    let answer = Box::pin(caller.signal_with_start_workflow(loser.clone())).await?;

    let before = winner.await?;
    assert_eq!(before.0.status.is_open(), !closes, "{case}");
    let expected = expected(conflict, reuse, holding, closes);
    match (&answer, expected) {
        (
            SignalWithStartResult::Signaled {
                run_key: key,
                run_id: id,
                first_execution_run_id,
            },
            Answer::Winner,
        ) => assert_eq!(
            (*key, *id, *first_execution_run_id),
            (run_key, run_id, first.unwrap_or(run_id)),
            "{case}"
        ),
        (SignalWithStartResult::Started { run_key: key, .. }, Answer::Started) => {
            assert_eq!(*key, loser.run_key, "{case}");
        }
        (
            SignalWithStartResult::Rejected {
                run_key: key,
                reason,
                ..
            },
            Answer::Refused(refusal),
        ) => assert_eq!((*key, *reason), (run_key, refusal), "{case}"),
        _ => panic!("{case}: expected {expected:?}, got {answer:?}"),
    }

    let runs = repo
        .inner
        .list_runs_for_namespace(loser.namespace_id)
        .await?;
    assert_eq!(
        runs.len(),
        if expected == Answer::Started { 2 } else { 1 },
        "{case}"
    );
    let after = image(&repo.inner, run_key).await?;
    if expected == Answer::Started && !closes {
        assert_eq!(after.0.status, ExecutionStatus::Terminated, "{case}");
    } else if expected == Answer::Winner && holding == Holding::Nothing {
        assert_eq!(after.0.signal_count, before.0.signal_count + 1, "{case}");
    } else {
        assert_eq!(after, before, "{case}");
    }
    Ok(())
}

// Feature: v132-lifecycle-fidelity, Property 26: a lost create is answered from the run that records its ID
#[tokio::test(start_paused = true)]
async fn lost_create_is_answered_from_the_run_that_records_its_request_id() -> Result<()> {
    for conflict in [
        WorkflowIdConflictPolicy::UseExisting,
        WorkflowIdConflictPolicy::Fail,
        WorkflowIdConflictPolicy::TerminateExisting,
    ] {
        for reuse in [
            WorkflowIdReusePolicy::AllowDuplicate,
            WorkflowIdReusePolicy::RejectDuplicate,
        ] {
            for holding in [
                Holding::Start,
                Holding::SignalWithStart,
                Holding::Attached,
                Holding::Update,
                Holding::Signal,
                Holding::Nothing,
            ] {
                for closes in [false, true] {
                    for chained in [false, true] {
                        lose_create(conflict, reuse, holding, closes, chained).await?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Queue a loss of `loser`'s next create to a new run, and return that run.
fn lose_to(
    repo: &ExplorationRepo,
    loser: &SignalWithStartRequest,
    holding: Holding,
    closes: bool,
) -> RunKey {
    let run_id = RunId::new();
    let run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, run_id);
    let store = repo.inner.clone();
    let now = loser.now;
    repo.lose_next_create(
        commit_winner(repo.inner.clone(), loser.clone(), run_id, None, holding),
        async move {
            if closes {
                let run = store.load_run(run_key).await?;
                commit(&store, run, terminate(now)).await?;
            }
            Ok(())
        },
    );
    run_key
}

/// A create lost in a late round is answered like one lost in the first
/// (`service/history/handler.go:1014-1042 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn create_lost_in_a_late_round_is_answered_from_its_winner() -> Result<()> {
    for earlier in [4, 9] {
        let repo = Arc::new(ExplorationRepo::default());
        let caller = runtime(repo.clone());
        let loser = losing_call(
            WorkflowIdConflictPolicy::Fail,
            WorkflowIdReusePolicy::AllowDuplicate,
        );
        for _ in 0..earlier {
            lose_to(&repo, &loser, Holding::Nothing, true);
        }
        let winner = lose_to(&repo, &loser, Holding::Start, false);
        let answer = Box::pin(caller.signal_with_start_workflow(loser)).await?;
        assert!(
            matches!(answer, SignalWithStartResult::Signaled { run_key, .. } if run_key == winner),
            "{earlier}: {answer:?}"
        );
    }
    Ok(())
}

/// A call that only loses ends with the deadline that v1.32.0 gives a caller
/// without one (`client/history/client.go:33-34, 288 @ v1.32.0`), and has
/// paused between its later rounds.
#[tokio::test(start_paused = true)]
async fn a_call_that_only_loses_creates_ends_at_its_deadline() -> Result<()> {
    const RACES: usize = 600;
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let loser = losing_call(
        WorkflowIdConflictPolicy::UseExisting,
        WorkflowIdReusePolicy::AllowDuplicate,
    );
    for _ in 0..RACES {
        lose_to(&repo, &loser, Holding::Nothing, true);
    }
    let begin = tokio::time::Instant::now();
    let error = Box::pin(caller.signal_with_start_workflow(loser))
        .await
        .expect_err("every create loses");
    let status = error
        .downcast_ref::<tonic::Status>()
        .expect("the call ends with a status");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    let elapsed = begin.elapsed();
    assert!(
        (30..31).contains(&elapsed.as_secs()),
        "the call ended after {elapsed:?}"
    );
    let unused = repo
        .create_races
        .lock()
        .expect("create-race lock poisoned")
        .len();
    let rounds = RACES - unused;
    assert!((100..500).contains(&rounds), "{rounds} rounds");
    Ok(())
}
