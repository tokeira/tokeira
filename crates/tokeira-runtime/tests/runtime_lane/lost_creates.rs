//! A call whose create the store refuses in favour of another run.
//!
//! The winner is committed straight to the store between the caller's policy
//! check and its create, so the caller's lane never has to run it. It can also
//! close there, before the create or before the caller hears of the refusal.

use super::*;
use tokeira_kernel::{
    AdmittedUpdateRequest, BasicKernel, Command, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    FieldChange, Kernel, RequestIdInfo, SignalWithStartRequest, StartWorkflowTaskRequest,
    TerminateRequest, UpdateExecutionOptionsRequest, UpdateProtocolBody, VersioningOverrideChange,
    WorkflowIdReusePolicy,
};
use tokeira_runtime::{
    MultiOperationError, ScheduleAction, ScheduleEntry, ScheduleId, ScheduleInfo, SchedulePatch,
    SchedulePolicies, ScheduleSpec, ScheduleState, ScheduleStore, SignalWithStartResult,
    StartRejectReason, StartWorkflowAction, TriggerImmediately, UpdateWaitPolicy,
    WorkflowExecutionStatus, schedule_workflow_id,
};
use tokeira_types::{ShardEpoch, WorkflowTaskToken};

/// The request ID of the call that loses its create.
pub(super) const ID: &str = "losing-call";

/// A call that starts a run under the workflow ID policies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Start,
    UpdateWithStart,
    SignalWithStart,
}

const CALLS: [Call; 3] = [Call::Start, Call::UpdateWithStart, Call::SignalWithStart];

/// When the winner closes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closes {
    Never,
    /// Before the losing create reaches the store.
    BeforeTheCreate,
    /// After the store refuses the create and before the caller hears.
    AfterTheRefusal,
}

/// How the winning run holds [`ID`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Holding {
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

pub(super) async fn commit(
    store: &InMemoryStore,
    loaded: LoadedRun,
    command: Command,
) -> Result<LoadedRun> {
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

pub(super) fn start_task(run: &LoadedRun, now: OffsetDateTime) -> Command {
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
    let accept = WorkflowCommand::ProtocolMessage {
        message_id: "accept".into(),
        body: UpdateProtocolBody::Accepted {
            update_id: "update".into(),
            accepted_request: Some(AdmittedUpdateRequest {
                request_id: ID.into(),
                ..AdmittedUpdateRequest::new("update", "handler", Payloads::default())
            }),
            sequencing_event_id: 1,
        },
    };
    complete_task(run, vec![accept], now)
}

pub(super) fn complete_task(
    run: &LoadedRun,
    commands: Vec<WorkflowCommand>,
    now: OffsetDateTime,
) -> Command {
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
        commands,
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

pub(super) fn terminate(now: OffsetDateTime) -> Command {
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
pub(super) async fn commit_winner(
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
        start.original_execution_run_id = Some(run_id);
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
        start.original_execution_run_id = Some(run_id);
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
    /// The start is deduplicated, which leaves an update-with-start no run.
    NotStarted,
}

/// A winner that records the ID as its start's, an attached start's or an
/// update's answers the call whether it is open or closed. Any other winner
/// meets the policies. A signal-with-start is then answered under every policy
/// with the winner's first run ID and no signal
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305`;
/// `service/history/api/startworkflow/api.go:324-385`;
/// `service/history/api/multioperation/api.go:189-232, 345-367 @ v1.32.0`).
fn expected(
    call: Call,
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
    holding: Holding,
    closes: Closes,
) -> Answer {
    let open = closes == Closes::Never;
    match holding {
        Holding::Start | Holding::SignalWithStart | Holding::Attached | Holding::Update => {
            // A running workflow takes the update for the start's own ID or
            // under USE_EXISTING.
            let updated = open
                && (matches!(holding, Holding::Start | Holding::SignalWithStart)
                    || conflict == WorkflowIdConflictPolicy::UseExisting);
            if call == Call::UpdateWithStart && !updated {
                Answer::NotStarted
            } else {
                Answer::Winner
            }
        }
        Holding::Signal | Holding::Nothing if open => match conflict {
            WorkflowIdConflictPolicy::Fail => {
                Answer::Refused(StartRejectReason::ConflictPolicyFail)
            }
            WorkflowIdConflictPolicy::TerminateExisting => Answer::Started,
            _ => Answer::Winner,
        },
        Holding::Signal | Holding::Nothing => match reuse {
            WorkflowIdReusePolicy::RejectDuplicate => {
                Answer::Refused(StartRejectReason::ReuseRejectDuplicate)
            }
            _ => Answer::Started,
        },
    }
}

/// `loser` as a plain start.
pub(super) fn as_start(loser: &SignalWithStartRequest) -> StartRequest {
    let mut start = start_request(loser.namespace_id, loser.workflow_id.clone(), ID);
    start.run_id = loser.run_id;
    start.run_key = loser.run_key;
    start.original_execution_run_id = Some(loser.run_id);
    start.now = loser.now;
    start.conflict_policy = loser.conflict_policy;
    start.reuse_policy = loser.reuse_policy;
    start
}

/// Make `call` as `loser` describes it. The answer names a run and, where the
/// call reports one, that run's first run.
async fn make(
    caller: &TokeiraRuntime<ExplorationRepo>,
    call: Call,
    loser: &SignalWithStartRequest,
) -> Result<(Answer, Option<(RunKey, RunId)>)> {
    Ok(match call {
        Call::Start => match Box::pin(caller.start_workflow_with_policy(as_start(loser))).await? {
            StartWorkflowResult::Started {
                run_key,
                first_execution_run_id,
                ..
            } => (Answer::Started, Some((run_key, first_execution_run_id))),
            StartWorkflowResult::Deduped {
                run_key,
                first_execution_run_id,
                ..
            }
            | StartWorkflowResult::UsedExisting {
                run_key,
                first_execution_run_id,
                ..
            } => (Answer::Winner, Some((run_key, first_execution_run_id))),
            StartWorkflowResult::Rejected {
                run_key,
                first_execution_run_id,
                reason,
                ..
            } => (
                Answer::Refused(reason),
                Some((run_key, first_execution_run_id)),
            ),
        },
        Call::UpdateWithStart => {
            let result = Box::pin(caller.execute_multi_operation(
                as_start(loser),
                AdmittedUpdateRequest::new("losing-update", "handler", Payloads::default()),
                RequestContext::unattributed(loser.now),
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            ))
            .await;
            match result {
                Ok(result) => (
                    if result.started {
                        Answer::Started
                    } else {
                        Answer::Winner
                    },
                    Some((result.run_key, result.first_execution_run_id)),
                ),
                Err(error) => match error.downcast::<MultiOperationError>()? {
                    MultiOperationError::StartRejected {
                        run_key,
                        first_execution_run_id,
                        reason,
                        ..
                    } => (
                        Answer::Refused(reason),
                        Some((run_key, first_execution_run_id)),
                    ),
                    MultiOperationError::StartDeduped => (Answer::NotStarted, None),
                    other => return Err(other.into()),
                },
            }
        }
        Call::SignalWithStart => {
            match Box::pin(caller.signal_with_start_workflow(loser.clone())).await? {
                SignalWithStartResult::Started {
                    run_key,
                    first_execution_run_id,
                    ..
                } => (Answer::Started, Some((run_key, first_execution_run_id))),
                SignalWithStartResult::Signaled {
                    run_key,
                    first_execution_run_id,
                    ..
                } => (Answer::Winner, Some((run_key, first_execution_run_id))),
                SignalWithStartResult::Rejected {
                    run_key,
                    first_execution_run_id,
                    reason,
                    ..
                } => (
                    Answer::Refused(reason),
                    Some((run_key, first_execution_run_id)),
                ),
            }
        }
    })
}

/// The call that loses its creates.
pub(super) fn losing_call(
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

/// Queue a loss of `loser`'s next create to a new run, and return that run.
fn lose_to(
    repo: &ExplorationRepo,
    loser: &SignalWithStartRequest,
    first: Option<RunId>,
    holding: Holding,
    closes: Closes,
) -> RunKey {
    let run_id = RunId::new();
    let run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, run_id);
    let now = loser.now;
    let end = move |store: InMemoryStore| async move {
        let run = store.load_run(run_key).await?;
        commit(&store, run, terminate(now)).await?;
        anyhow::Ok(())
    };
    let (store, winner) = (repo.inner.clone(), loser.clone());
    let refused = repo.inner.clone();
    repo.lose_next_create(
        async move {
            commit_winner(store.clone(), winner, run_id, first, holding).await?;
            if closes == Closes::BeforeTheCreate {
                end(store).await?;
            }
            Ok(())
        },
        async move {
            if closes == Closes::AfterTheRefusal {
                end(refused).await?;
            }
            Ok(())
        },
    );
    run_key
}

async fn lose_create(
    call: Call,
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
    holding: Holding,
    closes: Closes,
    chained: bool,
) -> Result<()> {
    let case = format!("{call:?} {conflict:?} {reuse:?} {holding:?} {closes:?} chained={chained}");
    let repo = Arc::new(ExplorationRepo::default());
    let caller = runtime(repo.clone());
    let loser = losing_call(conflict, reuse);
    let first = chained.then(RunId::new);
    let winner = lose_to(&repo, &loser, first, holding, closes);
    let (answer, run) = make(&caller, call, &loser).await?;

    let expected = expected(call, conflict, reuse, holding, closes);
    assert_eq!(answer, expected, "{case}");
    let after = image(&repo.inner, winner).await?;
    match run {
        Some(run) if answer == Answer::Started => {
            assert_eq!(run, (loser.run_key, loser.run_id), "{case}");
        }
        Some(run) => assert_eq!(run, (winner, first.unwrap_or(after.0.run_id)), "{case}"),
        None => assert_eq!(answer, Answer::NotStarted, "{case}"),
    }
    assert_eq!(
        repo.start_conflicts
            .lock()
            .expect("conflict log poisoned")
            .as_slice(),
        [(loser.run_key, winner)],
        "{case}"
    );

    let runs = repo
        .inner
        .list_runs_for_namespace(loser.namespace_id)
        .await?;
    assert_eq!(
        runs.len(),
        if expected == Answer::Started { 2 } else { 1 },
        "{case}"
    );
    let replaced = expected == Answer::Started && closes == Closes::Never;
    assert_eq!(
        after.0.status.is_open(),
        closes == Closes::Never && !replaced,
        "{case}"
    );
    // A signal is delivered only where the policies chose the winner.
    let held = u64::from(matches!(
        holding,
        Holding::Signal | Holding::SignalWithStart
    ));
    let signaled =
        call == Call::SignalWithStart && answer == Answer::Winner && holding == Holding::Nothing;
    assert_eq!(after.0.signal_count, held + u64::from(signaled), "{case}");
    Ok(())
}

// Feature: v132-lifecycle-fidelity, Property 26: a lost create is answered from the run that records its ID
// Feature: v132-lifecycle-fidelity, Property 37: a start is refused for a current run that its caller didn't see
#[tokio::test(start_paused = true)]
async fn lost_create_applies_the_calls_request_id_and_policies_to_its_winner() -> Result<()> {
    for call in CALLS {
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
                    for closes in [
                        Closes::Never,
                        Closes::BeforeTheCreate,
                        Closes::AfterTheRefusal,
                    ] {
                        for chained in [false, true] {
                            lose_create(call, conflict, reuse, holding, closes, chained).await?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// A TERMINATE_EXISTING call whose close and start don't fit in one commit ends
/// the running workflow first. Another run can start and close before its own
/// start commits, and is not the run that the call replaced.
#[tokio::test(start_paused = true)]
async fn separate_start_of_a_replacement_loses_to_a_closed_winner() -> Result<()> {
    for call in CALLS {
        for holding in [Holding::Start, Holding::Nothing] {
            let case = format!("{call:?} {holding:?}");
            let repo = Arc::new(ExplorationRepo::default());
            let caller = runtime(repo.clone());
            let loser = losing_call(
                WorkflowIdConflictPolicy::TerminateExisting,
                WorkflowIdReusePolicy::AllowDuplicate,
            );
            let mut old = as_start(&loser);
            old.run_id = RunId::new();
            old.run_key = RunKey::derive(old.namespace_id, &old.workflow_id, old.run_id);
            old.request.request_id = RequestId("old".into());
            caller.start_workflow(old.clone()).await?;
            *repo.pair_mode.lock().expect("pair mode poisoned") = 1;
            let winner = lose_to(&repo, &loser, None, holding, Closes::BeforeTheCreate);
            let (answer, run) = make(&caller, call, &loser).await?;
            // A signal-with-start has no refused create to answer from here, so
            // it applies its policies to the winner.
            let expected = match (holding, call) {
                (Holding::Nothing, _) | (_, Call::SignalWithStart) => Answer::Started,
                (_, Call::UpdateWithStart) => Answer::NotStarted,
                _ => Answer::Winner,
            };
            assert_eq!(answer, expected, "{case}");
            if let Some((run, _)) = run {
                let named = if expected == Answer::Started {
                    loser.run_key
                } else {
                    winner
                };
                assert_eq!(run, named, "{case}");
            }
            assert_eq!(
                existing(&repo.inner, old.run_key).await?.status,
                ExecutionStatus::Terminated,
                "{case}"
            );
            assert_eq!(
                repo.start_conflicts
                    .lock()
                    .expect("conflict log poisoned")
                    .as_slice(),
                [(loser.run_key, winner)],
                "{case}"
            );
        }
    }
    Ok(())
}

/// Without a race, a call follows a closed run at its first try.
#[tokio::test(start_paused = true)]
async fn start_after_a_closed_run_is_not_refused() -> Result<()> {
    for call in CALLS {
        for replaced in [false, true] {
            let repo = Arc::new(ExplorationRepo::default());
            let caller = runtime(repo.clone());
            let loser = losing_call(
                WorkflowIdConflictPolicy::TerminateExisting,
                WorkflowIdReusePolicy::AllowDuplicate,
            );
            let now = loser.now;
            let mut old = as_start(&loser);
            old.run_id = RunId::new();
            old.run_key = RunKey::derive(old.namespace_id, &old.workflow_id, old.run_id);
            old.request.request_id = RequestId("old".into());
            let run = commit(&repo.inner, LoadedRun::Absent, Command::Start(old)).await?;
            if replaced {
                *repo.pair_mode.lock().expect("pair mode poisoned") = 1;
            } else {
                commit(&repo.inner, run, terminate(now)).await?;
            }
            let (answer, run) = make(&caller, call, &loser).await?;
            assert_eq!(answer, Answer::Started, "{call:?} {replaced}");
            assert_eq!(
                run,
                Some((loser.run_key, loser.run_id)),
                "{call:?} {replaced}"
            );
            assert_eq!(
                repo.start_conflicts
                    .lock()
                    .expect("conflict log poisoned")
                    .as_slice(),
                []
            );
        }
    }
    Ok(())
}

/// A schedule's action starts its run through the same check, and its policies
/// let it follow a closed winner.
#[tokio::test(start_paused = true)]
async fn scheduled_start_follows_a_closed_winner_that_it_has_seen() -> Result<()> {
    let repo = Arc::new(ExplorationRepo::default());
    let caller = Arc::new(runtime(repo.clone()));
    let mut loser = losing_call(
        WorkflowIdConflictPolicy::Fail,
        WorkflowIdReusePolicy::AllowDuplicate,
    );
    // The action's run has its nominal second in its workflow ID.
    let authored = loser.workflow_id.clone();
    loser.workflow_id = schedule_workflow_id(&authored, loser.now);
    let winner = lose_to(
        &repo,
        &loser,
        None,
        Holding::Nothing,
        Closes::BeforeTheCreate,
    );
    let schedules = Arc::new(ScheduleStore::new(
        Arc::new(repo.inner.clone()),
        "node",
        true,
        caller.shutdown_handle(),
    ));
    let schedule_id = ScheduleId("schedule".into());
    let entry = ScheduleEntry {
        schedule_id: schedule_id.clone(),
        namespace_id: loser.namespace_id,
        namespace: "default".into(),
        spec: ScheduleSpec::default(),
        action: ScheduleAction {
            start_workflow: Some(StartWorkflowAction {
                workflow_id: authored,
                workflow_type: loser.workflow_type.clone(),
                task_queue: loser.task_queue.clone(),
                input: Payloads::default(),
                header: None,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: None,
                retry_policy: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                search_attribute_clears: Default::default(),
                user_metadata: None,
                priority: None,
            }),
            described: None,
        },
        policies: SchedulePolicies {
            keep_original_workflow_id: true,
            ..SchedulePolicies::default()
        },
        state: ScheduleState::default(),
        info: ScheduleInfo::new(loser.now),
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        last_completion_result: None,
        continued_failure: None,
        conflict_token: Vec::new(),
    };
    let trigger = SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            overlap_policy: None,
            scheduled_time: Some(loser.now),
        }),
        ..Default::default()
    };
    schedules
        .submit_create(&caller, entry, Some(trigger), "create")
        .await?;
    let info = loop {
        let entry = schedules.describe(loser.namespace_id, &schedule_id).await?;
        if entry.info.action_count > 0 {
            break entry.info;
        }
        tokio::task::yield_now().await;
    };
    let action = info.recent_actions.last().expect("the action is recorded");
    assert_eq!(
        action.start_workflow_status,
        WorkflowExecutionStatus::Running
    );
    let run = info.running_workflows.first().expect("the action's run");
    assert_eq!(
        repo.start_conflicts
            .lock()
            .expect("conflict log poisoned")
            .as_slice(),
        [(run.run_key, winner)]
    );
    assert!(existing(&repo.inner, run.run_key).await?.status.is_open());
    Ok(())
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
            lose_to(
                &repo,
                &loser,
                None,
                Holding::Nothing,
                Closes::AfterTheRefusal,
            );
        }
        let winner = lose_to(&repo, &loser, None, Holding::Start, Closes::Never);
        let answer = Box::pin(caller.signal_with_start_workflow(loser)).await?;
        assert!(
            matches!(answer, SignalWithStartResult::Signaled { run_key, .. } if run_key == winner),
            "{earlier}: {answer:?}"
        );
    }
    Ok(())
}

/// v1.32.0 answers a lost start with `Unavailable` and makes it again, twice at each
/// of three levels, so the eighth loss is the caller's
/// (`service/history/handler.go:2281-2302`; `service/history/fx.go:264-268`;
/// `common/resource/fx.go:328-334`; `service/frontend/fx.go:386-391`;
/// `common/util.go:45-56 @ v1.32.0`). An update-with-start gets the same rounds and
/// answer by choice: v1.32.0 fails it at its first refused create
/// (`service/history/api/multioperation/api.go:344-353, 399-418`;
/// `common/util.go:356-374 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn start_is_tried_eight_times() -> Result<()> {
    for call in [Call::Start, Call::UpdateWithStart] {
        for losses in [7, 8, 9] {
            let case = format!("{call:?} {losses}");
            let repo = Arc::new(ExplorationRepo::default());
            let caller = runtime(repo.clone());
            let loser = losing_call(
                WorkflowIdConflictPolicy::Fail,
                WorkflowIdReusePolicy::AllowDuplicate,
            );
            for _ in 0..losses {
                lose_to(
                    &repo,
                    &loser,
                    None,
                    Holding::Nothing,
                    Closes::AfterTheRefusal,
                );
            }
            let answer = make(&caller, call, &loser).await;
            if losses == 7 {
                assert_eq!(
                    answer?,
                    (Answer::Started, Some((loser.run_key, loser.run_id))),
                    "{case}"
                );
            } else {
                let error = answer.expect_err("every create loses");
                let unavailable = if call == Call::Start {
                    error
                        .downcast_ref::<tonic::Status>()
                        .is_some_and(|status| status.code() == tonic::Code::Unavailable)
                } else {
                    matches!(
                        error.downcast_ref::<MultiOperationError>(),
                        Some(MultiOperationError::StartLost)
                    )
                };
                assert!(unavailable, "{case}: {error:#}");
                assert_eq!(
                    repo.inner.load_run(loser.run_key).await?,
                    LoadedRun::Absent,
                    "{case}"
                );
            }
            let tried = repo
                .start_conflicts
                .lock()
                .expect("conflict log poisoned")
                .len();
            assert_eq!(tried, losses.min(8), "{case}");
        }
    }
    Ok(())
}

/// The running workflow that a start attaches to can close first. The reuse policy
/// then decides, as for any closed workflow
/// (`service/history/api/startworkflow/api.go:728-730, 761-782 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn start_that_attaches_to_a_closing_run_follows_the_reuse_policy() -> Result<()> {
    for reuse in [
        WorkflowIdReusePolicy::AllowDuplicate,
        WorkflowIdReusePolicy::RejectDuplicate,
    ] {
        let repo = Arc::new(ExplorationRepo::default());
        let loser = losing_call(WorkflowIdConflictPolicy::UseExisting, reuse);
        let run_id = RunId::new();
        let run_key = RunKey::derive(loser.namespace_id, &loser.workflow_id, run_id);
        commit_winner(
            repo.inner.clone(),
            loser.clone(),
            run_id,
            None,
            Holding::Nothing,
        )
        .await?;
        let mut start = as_start(&loser);
        start.on_conflict_options = Some(tokeira_kernel::OnConflictOptions {
            attach_request_id: true,
            ..Default::default()
        });
        // The start's own read finds the run open. It closes before the lane's.
        let (hook, store, now) = (repo.clone(), repo.inner.clone(), loser.now);
        repo.race_read("load_run", async move {
            hook.race_read("load_run", async move {
                let run = store.load_run(run_key).await?;
                commit(&store, run, terminate(now)).await?;
                Ok(())
            });
            Ok(())
        });
        let answer = Box::pin(runtime(repo.clone()).start_workflow_with_policy(start)).await?;
        if reuse == WorkflowIdReusePolicy::AllowDuplicate {
            assert!(
                matches!(answer, StartWorkflowResult::Started { run_key, .. }
                    if run_key == loser.run_key),
                "{answer:?}"
            );
        } else {
            assert!(
                matches!(answer, StartWorkflowResult::Rejected { run_id: closed, reason, .. }
                    if closed == run_id && reason == StartRejectReason::ReuseRejectDuplicate),
                "{answer:?}"
            );
        }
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
        lose_to(
            &repo,
            &loser,
            None,
            Holding::Nothing,
            Closes::BeforeTheCreate,
        );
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
