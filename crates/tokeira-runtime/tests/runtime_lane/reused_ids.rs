//! A request whose ID its run already holds for a signal or another request.
//!
//! v1.32.0 asks the run what the request needs to know, and never whether the
//! ID was used: a cancellation asks whether one was requested
//! (`service/history/api/requestcancelworkflow/api.go:73-81 @ v1.32.0`), a pause
//! and an unpause ask for the status (`pauseworkflow/api.go:59-69`,
//! `unpauseworkflow/api.go:59-61`), and a start that attaches asks for the IDs of
//! starts and updates (`startworkflow/api.go:338-359`).

use super::{
    lost_creates::{ID, as_start, commit, complete_task, start_task},
    signal_ids::{Held, Route, context, send, setup, signals},
    *,
};
use tokeira_kernel::{
    ActivityControlTarget, ActivityPriorityPatch, CallbackSpec, CallbackState, CallbackTrigger,
    CancelRequest, CompletionCallback, FieldChange, OnConflictOptions, PauseActivityRequest,
    PauseWorkflowRequest, SignalWithStartRequest, UnpauseWorkflowRequest,
};
use tokeira_runtime::{
    KernelRejected, ResetActivitiesRequest, UnpauseActivitiesRequest,
    UpdateActivitiesOptionsRequest,
};
use tokeira_types::TaskQueueName;

/// The request that comes after the ID was used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Later {
    Cancel,
    Pause,
    Unpause,
    /// A start under USE_EXISTING that attaches its ID and a callback.
    Attach,
}

const LATER: [Later; 4] = [Later::Cancel, Later::Pause, Later::Unpause, Later::Attach];

fn attaching(call: &SignalWithStartRequest, options: OnConflictOptions) -> StartRequest {
    let mut start = as_start(call);
    start.run_id = RunId::new();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    start.original_execution_run_id = Some(start.run_id);
    start.on_conflict_options = Some(options);
    start.links = vec![tokeira_kernel::Link::BatchJob {
        job_id: "attached".into(),
    }];
    start.completion_callbacks = vec![CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: "https://callback.example/run".into(),
            header: Default::default(),
        },
        links: Vec::new(),
        trigger: CallbackTrigger::WorkflowClosed,
        registration_time: None,
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        last_attempt_complete_time: None,
        next_attempt_at: None,
    }];
    start
}

/// The ID and the callback, as v1.32.0 lets a client attach a callback.
const WITH_ID: OnConflictOptions = OnConflictOptions {
    attach_request_id: true,
    attach_completion_callbacks: true,
    attach_links: false,
};

/// Make `later` with the request ID `id`.
async fn make(
    caller: &TokeiraRuntime<ExplorationRepo>,
    call: &SignalWithStartRequest,
    later: Later,
    id: &str,
) -> Result<()> {
    let execution = ExecutionRef {
        namespace_id: call.namespace_id,
        workflow_id: call.workflow_id.clone(),
        run_id: None,
    };
    let now = call.now;
    match later {
        Later::Cancel => {
            let cancel = CancelRequest {
                first_execution_run_id: None,
                reason: "stop".into(),
                external_initiator: None,
                external_initiated_event_id: 0,
                links: Vec::new(),
                request: context(id, now),
                now,
            };
            caller.cancel_workflow(execution, cancel).await?;
        }
        Later::Pause => {
            let pause = PauseWorkflowRequest {
                identity: "client".into(),
                reason: "hold".into(),
                request: context(id, now),
                now,
            };
            caller.pause_workflow(execution, pause).await?;
        }
        Later::Unpause => {
            let unpause = UnpauseWorkflowRequest {
                identity: "client".into(),
                reason: "go on".into(),
                request: context(id, now),
                now,
            };
            caller.unpause_workflow(execution, unpause).await?;
        }
        Later::Attach => {
            let mut start = attaching(call, WITH_ID);
            start.request.request_id = RequestId(id.into());
            Box::pin(caller.start_workflow_with_policy(start)).await?;
        }
    }
    Ok(())
}

/// How often the run holds the event of `later`, written or buffered.
async fn made(store: &InMemoryStore, key: RunKey, later: Later) -> Result<usize> {
    let written = store.read_history_to_end(key, 0).await?;
    let buffered = existing(store, key).await?.buffered_events;
    Ok(written
        .iter()
        .map(|event| &event.kind)
        .chain(buffered.iter().map(|event| &event.kind))
        .filter(|kind| match later {
            Later::Cancel => {
                matches!(
                    kind,
                    HistoryEventKind::WorkflowExecutionCancelRequested { .. }
                )
            }
            Later::Pause => matches!(kind, HistoryEventKind::WorkflowExecutionPaused { .. }),
            Later::Unpause => matches!(kind, HistoryEventKind::WorkflowExecutionUnpaused { .. }),
            Later::Attach => {
                matches!(
                    kind,
                    HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
                )
            }
        })
        .count())
}

fn is_not_paused(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(tokeira_kernel::Reject::NotPaused))
    )
}

// Feature: v132-lifecycle-fidelity, Property 40: a request is carried out whatever else used its request ID
#[tokio::test(start_paused = true)]
async fn request_is_carried_out_whatever_used_its_id() -> Result<()> {
    let mut buffered = 0;
    for later in LATER {
        for held in [
            Held::Start,
            Held::Attached,
            Held::Update,
            Held::Cancel,
            Held::Nothing,
        ] {
            for signaled in [false, true] {
                for started in [false, true] {
                    let case = format!("{later:?} {held:?} signaled={signaled} started={started}");
                    let (repo, store, call, key) = setup(held).await?;
                    let caller = runtime(repo.clone());
                    let before = existing(&store, key).await?;
                    // What a client sends is buffered while a worker holds a task.
                    let started = started
                        && before
                            .pending_workflow_task
                            .as_ref()
                            .is_some_and(|task| task.started_event_id.is_none());
                    if started {
                        let run = LoadedRun::Existing(before);
                        let task = start_task(&run, call.now);
                        commit(&store, run, task).await?;
                        buffered += 1;
                    }
                    if signaled {
                        send(&caller, &call, Route::Signal, key).await?;
                        assert_eq!(signals(&store, key).await?, 1, "{case}");
                    }
                    if later == Later::Unpause {
                        make(&caller, &call, Later::Pause, "earlier pause").await?;
                    }

                    // The run knows a cancellation, and the ID of a start or an
                    // update, by itself.
                    let known = match later {
                        Later::Cancel => matches!(held, Held::Cancel),
                        Later::Attach => {
                            matches!(held, Held::Start | Held::Attached | Held::Update)
                        }
                        Later::Pause | Later::Unpause => false,
                    };
                    let earlier = made(&store, key, later).await?;
                    make(&caller, &call, later, ID).await?;
                    let mut once = existing(&store, key).await?;
                    assert_eq!(
                        made(&store, key, later).await?,
                        earlier + usize::from(!known),
                        "{case}"
                    );
                    if later == Later::Attach {
                        assert_eq!(
                            once.completion_callbacks.len(),
                            usize::from(!known),
                            "{case}"
                        );
                    }

                    // Its repeat changes nothing.
                    let repeat = make(&caller, &call, later, ID).await;
                    if later == Later::Unpause {
                        let error = repeat.expect_err("the run is no longer paused");
                        assert!(is_not_paused(&error), "{case}: {error:#}");
                    } else {
                        repeat?;
                    }
                    // It can commit a transition, but an empty one.
                    let twice = existing(&store, key).await?;
                    once.transition_seq = twice.transition_seq;
                    assert_eq!(twice, once, "{case}");

                    // The signal is still a repeat, or still new.
                    let answer = send(&caller, &call, Route::Signal, key).await?;
                    assert_eq!(answer, Some(!signaled), "{case}");
                    assert_eq!(signals(&store, key).await?, 1, "{case}");
                }
            }
        }
    }
    assert!(buffered > 0, "no case had a task in a worker's hands");
    Ok(())
}

/// Each pause and unpause depends on the run's status alone, so a client can use
/// one ID for all of them.
#[tokio::test(start_paused = true)]
async fn one_id_pauses_and_unpauses_a_run_again_and_again() -> Result<()> {
    let (repo, store, call, key) = setup(Held::Nothing).await?;
    let caller = runtime(repo);
    for round in 1..=3 {
        make(&caller, &call, Later::Pause, ID).await?;
        assert_eq!(made(&store, key, Later::Pause).await?, round);
        make(&caller, &call, Later::Unpause, ID).await?;
        assert_eq!(made(&store, key, Later::Unpause).await?, round);
    }
    Ok(())
}

/// Let a worker schedule the activity `activity` in the run.
pub(super) async fn schedule_activity(
    store: &InMemoryStore,
    key: RunKey,
    now: OffsetDateTime,
) -> Result<()> {
    let run = store.load_run(key).await?;
    let task = start_task(&run, now);
    let run = commit(store, run, task).await?;
    let schedule = WorkflowCommand::ScheduleActivity {
        activity_id: "activity".into(),
        activity_type: "activity-type".into(),
        task_queue: TaskQueueName("activities".into()),
        input: Payloads::default(),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: None,
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: Some(Duration::minutes(5)),
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
        heartbeat_timeout: None,
        priority: None,
    };
    let done = complete_task(&run, vec![schedule], now);
    commit(store, run, done).await?;
    Ok(())
}

/// Every options update, unpause and reset of an activity is carried out, also with an
/// ID that the run or an earlier call used, and a signal can still take that ID
/// (`updateactivityoptions/api.go:56-90`, `unpauseactivity/api.go:26-46`,
/// `resetactivity/api.go:31-81 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn one_id_controls_an_activity_again_and_again() -> Result<()> {
    for held in [Held::Start, Held::Nothing] {
        let (repo, store, call, key) = setup(held).await?;
        schedule_activity(&store, key, call.now).await?;
        let caller = runtime(repo);
        let (request, now) = (context(ID, call.now), call.now);
        let target = ActivityControlTarget::Id("activity".into());
        for round in 1..=2 {
            let timeout = Some(Duration::minutes(round));
            let options = UpdateActivitiesOptionsRequest {
                target: target.clone(),
                task_queue: FieldChange::Unchanged,
                schedule_to_close_timeout: FieldChange::Unchanged,
                schedule_to_start_timeout: FieldChange::Unchanged,
                start_to_close_timeout: FieldChange::Set(timeout),
                heartbeat_timeout: FieldChange::Unchanged,
                retry_policy: Default::default(),
                priority: ActivityPriorityPatch::Unchanged,
                restore_original_options: false,
                request: request.clone(),
                now,
            };
            caller.update_activity_options(key, options).await?;
            let updated = existing(&store, key).await?.activities["activity"].clone();
            assert_eq!(updated.start_to_close_timeout, timeout, "{held:?}");

            let pause = PauseActivityRequest {
                pause_request_id: ID.into(),
                target: target.clone(),
                identity: "client".into(),
                reason: "hold".into(),
                rule_id: None,
                request: request.clone(),
                now,
            };
            caller.pause_activities(key, pause).await?;
            let unpause = UnpauseActivitiesRequest {
                target: target.clone(),
                reset_attempts: false,
                reset_heartbeat: false,
                jitter: None,
                request: request.clone(),
                now,
            };
            caller.unpause_activities(key, unpause).await?;
            let unpaused = existing(&store, key).await?.activities["activity"].clone();
            assert_eq!(unpaused.pause_info, None, "{held:?} round {round}");

            let reset = ResetActivitiesRequest {
                target: target.clone(),
                reset_heartbeat: false,
                keep_paused: false,
                jitter: None,
                restore_original_options: false,
                request: request.clone(),
                now,
            };
            caller.reset_activities(key, reset).await?;
            let reset = existing(&store, key).await?.activities["activity"].clone();
            assert!(reset.stamp > unpaused.stamp, "{held:?} round {round}");
        }
        assert_eq!(
            send(&caller, &call, Route::Signal, key).await?,
            Some(true),
            "{held:?}"
        );
        assert_eq!(signals(&store, key).await?, 1, "{held:?}");
    }
    Ok(())
}

/// Two copies of a start arrive together and both choose to attach. One attaches
/// after the other has looked for the ID in the run.
#[tokio::test(start_paused = true)]
async fn racing_copies_of_a_start_attach_once() -> Result<()> {
    for signaled in [false, true] {
        let (repo, store, call, key) = setup(Held::Nothing).await?;
        let caller = runtime(repo.clone());
        if signaled {
            send(&caller, &call, Route::Signal, key).await?;
        }
        // The first read of the run is the caller's own, and the next the lane's.
        let (hook, racing, copy) = (repo.clone(), store.clone(), call.clone());
        repo.race_read("load_run", async move {
            hook.race_read("load_run", async move {
                let other = runtime(Arc::new(ExplorationRepo {
                    inner: racing,
                    ..Default::default()
                }));
                make(&other, &copy, Later::Attach, ID).await
            });
            Ok(())
        });
        // A new runtime holds no run in its lanes' caches.
        let caller = runtime(repo.clone());
        let start = attaching(&call, WITH_ID);
        let answer = Box::pin(caller.start_workflow_with_policy(start)).await?;
        assert!(
            matches!(answer, StartWorkflowResult::UsedExisting { run_key, .. } if run_key == key),
            "{answer:?}"
        );
        assert!(repo.read_race.lock().expect("poisoned").is_none());
        assert_eq!(made(&store, key, Later::Attach).await?, 1, "{signaled}");
        let state = existing(&store, key).await?;
        assert_eq!(state.completion_callbacks.len(), 1, "{signaled}");
    }
    Ok(())
}

/// A start that attaches only its links leaves no ID with the run, so every copy
/// of it attaches them (`startworkflow/api.go:707-740 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn start_that_attaches_no_id_attaches_each_time() -> Result<()> {
    let (repo, store, call, key) = setup(Held::Nothing).await?;
    let caller = runtime(repo);
    let links = OnConflictOptions {
        attach_request_id: false,
        attach_completion_callbacks: false,
        attach_links: true,
    };
    for sent in 1..=2 {
        let start = attaching(&call, links.clone());
        let answer = Box::pin(caller.start_workflow_with_policy(start)).await?;
        assert!(
            matches!(answer, StartWorkflowResult::UsedExisting { run_key, .. } if run_key == key),
            "{answer:?}"
        );
        assert_eq!(made(&store, key, Later::Attach).await?, sent);
    }
    Ok(())
}
