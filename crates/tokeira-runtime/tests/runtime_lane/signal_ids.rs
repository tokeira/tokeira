//! A signal whose request ID its run already holds for another kind of request.
//!
//! v1.32.0 keeps the request IDs of a run's signals in a set of their own
//! (`IsSignalRequested`, `service/history/workflow/mutable_state_impl.go:2511-2530
//! @ v1.32.0`), so the signal is delivered once and only its repeats are not.

use super::{
    lost_creates::{
        Holding, ID, commit, commit_winner, complete_task, losing_call, start_task, terminate,
    },
    *,
};
use tokeira_kernel::{
    BasicKernel, CancelRequest, Command, FieldChange, Kernel, RequestDedupeOp,
    SignalWithStartRequest, UpdateExecutionOptionsRequest, VersioningOverrideChange,
    WorkflowIdReusePolicy,
};
use tokeira_runtime::{
    CurrentRunChanged, DeleteWorkflowRequest, KernelRejected, SignalWithStartResult,
};

/// How the signal reaches the run.
#[derive(Clone, Copy, Debug)]
pub(super) enum Route {
    Signal,
    SignalWithStart,
}

const ROUTES: [Route; 2] = [Route::Signal, Route::SignalWithStart];

/// The request for which the run already holds the signal's ID.
#[derive(Clone, Copy, Debug)]
pub(super) enum Held {
    Start,
    /// A start that attached to the run on a node of 0.9.1.
    Attached,
    Update,
    /// A cancellation that a node of 0.9.1 took.
    Cancel,
    Nothing,
}

pub(super) fn context(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        ..RequestContext::unattributed(now)
    }
}

/// Commit `command` with a request record of `id`, as a node of 0.9.1 does for an
/// attached start and for a cancellation.
async fn commit_recorded(
    store: &InMemoryStore,
    key: RunKey,
    command: Command,
    id: &str,
) -> Result<()> {
    let mut transition = BasicKernel
        .apply(store.load_run(key).await?, command)
        .expect("the run takes the command");
    let record = RequestDedupeOp {
        request_id: RequestId(id.into()),
    };
    if !transition.request_dedupe_ops.contains(&record) {
        transition.request_dedupe_ops.push(record);
    }
    let result = store
        .commit_transition(key, transition, WriteFence::Unfenced)
        .await?;
    applied_state(&result);
    Ok(())
}

/// What a start that attaches to the run commits.
fn attach(id: &str, now: OffsetDateTime) -> Command {
    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        priority: FieldChange::Unchanged,
        versioning_override: VersioningOverrideChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: Some(id.into()),
        completion_callback_limit: None,
        request: context(id, now),
        now,
    })
}

/// A run that holds [`ID`] for `held`.
async fn held_run(
    store: &InMemoryStore,
    call: &SignalWithStartRequest,
    held: Held,
) -> Result<RunKey> {
    let run_id = RunId::new();
    let run_key = RunKey::derive(call.namespace_id, &call.workflow_id, run_id);
    let holding = match held {
        Held::Start => Holding::Start,
        Held::Update => Holding::Update,
        Held::Attached | Held::Cancel | Held::Nothing => Holding::Nothing,
    };
    commit_winner(store.clone(), call.clone(), run_id, None, holding).await?;
    let command = match held {
        Held::Attached => attach(ID, call.now),
        Held::Cancel => Command::Cancel(CancelRequest {
            first_execution_run_id: None,
            reason: "stop".into(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            request: context(ID, call.now),
            now: call.now,
        }),
        Held::Start | Held::Update | Held::Nothing => return Ok(run_key),
    };
    commit_recorded(store, run_key, command, ID).await?;
    Ok(run_key)
}

/// A repository, its store, and a run that holds [`ID`] for `held`.
pub(super) async fn setup(
    held: Held,
) -> Result<(
    Arc<ExplorationRepo>,
    InMemoryStore,
    SignalWithStartRequest,
    RunKey,
)> {
    let repo = Arc::new(ExplorationRepo::default());
    let store = repo.inner.clone();
    let call = losing_call(
        WorkflowIdConflictPolicy::UseExisting,
        WorkflowIdReusePolicy::AllowDuplicate,
    );
    let key = held_run(&store, &call, held).await?;
    Ok((repo, store, call, key))
}

/// Send a signal with the request ID `id` to the run, or to the workflow's
/// current run.
async fn send_id(
    caller: &TokeiraRuntime<ExplorationRepo>,
    call: &SignalWithStartRequest,
    run_id: Option<RunId>,
    id: &str,
) -> Result<CommitResult> {
    let mut signal = super::super::signal_request(id);
    signal.now = call.now;
    let execution = ExecutionRef {
        namespace_id: call.namespace_id,
        workflow_id: call.workflow_id.clone(),
        run_id,
    };
    Box::pin(caller.signal_workflow(execution, signal)).await
}

/// Send the signal of `call` and return whether the run took it as new. A
/// signal-with-start doesn't say.
pub(super) async fn send(
    caller: &TokeiraRuntime<ExplorationRepo>,
    call: &SignalWithStartRequest,
    route: Route,
    run: RunKey,
) -> Result<Option<bool>> {
    match route {
        Route::Signal => match send_id(caller, call, None, ID).await? {
            CommitResult::Applied { .. } => Ok(Some(true)),
            CommitResult::Duplicate => Ok(Some(false)),
            other => panic!("unexpected {other:?}"),
        },
        Route::SignalWithStart => {
            match Box::pin(caller.signal_with_start_workflow(call.clone())).await? {
                SignalWithStartResult::Signaled { run_key, .. } => assert_eq!(run_key, run),
                other => panic!("unexpected {other:?}"),
            }
            Ok(None)
        }
    }
}

fn is_closed_refusal(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(tokeira_kernel::Reject::RunClosed(_)))
    )
}

/// How often the run holds the signal, written or buffered.
pub(super) async fn signals(store: &InMemoryStore, key: RunKey) -> Result<usize> {
    let is_signal = |kind: &HistoryEventKind| {
        matches!(kind, HistoryEventKind::WorkflowExecutionSignaled { request_id, .. }
            if request_id == ID)
    };
    let written = store.read_history_to_end(key, 0).await?;
    let buffered = existing(store, key).await?.buffered_events;
    Ok(written
        .iter()
        .map(|event| &event.kind)
        .chain(buffered.iter().map(|event| &event.kind))
        .filter(|kind| is_signal(kind))
        .count())
}

async fn close(store: &InMemoryStore, key: RunKey, now: OffsetDateTime) -> Result<()> {
    commit(store, store.load_run(key).await?, terminate(now)).await?;
    Ok(())
}

// Feature: v132-lifecycle-fidelity, Property 39: a run delivers one signal for each request ID, whatever else holds the ID
#[tokio::test(start_paused = true)]
async fn signal_is_delivered_once_whatever_else_holds_its_request_id() -> Result<()> {
    let mut buffered = 0;
    for held in [
        Held::Start,
        Held::Attached,
        Held::Update,
        Held::Cancel,
        Held::Nothing,
    ] {
        for route in ROUTES {
            for repeat in ROUTES {
                for started in [false, true] {
                    let case = format!("{held:?} {route:?} {repeat:?} started={started}");
                    let (repo, store, call, key) = setup(held).await?;
                    let before = existing(&store, key).await?;
                    // A signal is buffered while a worker holds a task.
                    let started = started
                        && before
                            .pending_workflow_task
                            .as_ref()
                            .is_some_and(|task| task.started_event_id.is_none());
                    if started {
                        let run = LoadedRun::Existing(before);
                        let task = start_task(&run, call.now);
                        commit(&store, run, task).await?;
                    }

                    let caller = runtime(repo.clone());
                    let first = send(&caller, &call, route, key).await?;
                    assert_ne!(first, Some(false), "{case}: the signal was dropped");
                    let once = existing(&store, key).await?;
                    assert_eq!(once.buffered_events.is_empty(), !started, "{case}");
                    buffered += usize::from(started);
                    assert_eq!(signals(&store, key).await?, 1, "{case}");
                    assert_eq!(once.signal_count, 1, "{case}");

                    let second = send(&caller, &call, repeat, key).await?;
                    assert_ne!(second, Some(true), "{case}: the repeat was delivered");
                    assert_eq!(existing(&store, key).await?, once, "{case}");

                    // The signal is still known once its task completes.
                    if started {
                        let run = LoadedRun::Existing(once);
                        let done = complete_task(&run, Vec::new(), call.now);
                        commit(&store, run, done).await?;
                        let flushed = existing(&store, key).await?;
                        assert!(flushed.buffered_events.is_empty(), "{case}");
                        let caller = runtime(repo.clone());
                        let third = send(&caller, &call, repeat, key).await?;
                        assert_ne!(third, Some(true), "{case}: the repeat was delivered");
                        assert_eq!(existing(&store, key).await?, flushed, "{case}");
                    }

                    // A closed run answers a repeat of its own signal alone.
                    close(&store, key, call.now).await?;
                    let closed = existing(&store, key).await?;
                    let answer =
                        send_id(&runtime(repo.clone()), &call, Some(closed.run_id), ID).await?;
                    assert_eq!(answer, CommitResult::Duplicate, "{case}");
                }
            }
        }
    }
    assert!(buffered > 0, "no case buffered its signal");
    Ok(())
}

/// A closed run refuses a signal it never had, although another request to it
/// used the ID.
#[tokio::test(start_paused = true)]
async fn closed_run_refuses_a_signal_with_another_requests_id() -> Result<()> {
    for held in [Held::Start, Held::Attached, Held::Cancel] {
        let (repo, store, call, key) = setup(held).await?;
        close(&store, key, call.now).await?;
        let closed = existing(&store, key).await?;
        let error = send_id(&runtime(repo), &call, Some(closed.run_id), ID)
            .await
            .expect_err("the run has closed and holds no such signal");
        assert!(is_closed_refusal(&error), "{held:?}: {error:#}");
        assert_eq!(existing(&store, key).await?, closed, "{held:?}");
    }
    Ok(())
}

/// Add `count` events to the run, with one ordinary signal's transition. Its
/// request ID is returned.
async fn lengthen(store: &InMemoryStore, key: RunKey, count: i64) -> Result<String> {
    let id = format!("filler-{}", existing(store, key).await?.last_event_id);
    let run = store.load_run(key).await?;
    let mut transition = BasicKernel
        .apply(run, Command::Signal(super::super::signal_request(&id)))
        .expect("the run is open");
    assert_eq!(transition.history_events.len(), 1);
    let filler = transition.history_events[0].clone();
    for offset in 1..count {
        let mut event = filler.clone();
        event.event_id += offset;
        transition.next_state.last_event_id = event.event_id;
        transition.history_events.push(event);
        transition.event_principals.push(None);
    }
    let result = store
        .commit_transition(key, transition, WriteFence::Unfenced)
        .await?;
    applied_state(&result);
    Ok(id)
}

/// Read what [`ExplorationRepo`] logged since the last look.
fn calls(repo: &ExplorationRepo) -> Vec<&'static str> {
    std::mem::take(&mut *repo.calls.lock().expect("call log lock poisoned"))
}

/// The reads that decide whether the run has applied the signal, which follow the
/// commit that the store answered as a duplicate. The lane reads no history and no
/// request record, before or after them.
fn check(calls: &[&'static str]) -> Vec<&'static str> {
    let is_ours = |call: &&str| !matches!(*call, "commit" | "load_run" | "resolve_execution");
    let from = 1 + calls
        .iter()
        .position(|call| *call == "commit")
        .expect("the signal was submitted");
    let to = calls.iter().rposition(is_ours).expect("the run was asked");
    assert!(!calls[..from].iter().any(is_ours), "{calls:?}");
    let check = calls[from..=to].to_vec();
    assert!(!check.contains(&"commit"), "{calls:?}");
    check
}

/// The number that `run_applied_signal` states for a history of 51,200 events.
const MOST_READS: usize = 21;

/// The longest history that a run can have and still take a signal.
const LONGEST: i64 = tokeira_kernel::limits::HISTORY_COUNT_LIMIT_ERROR as i64;

/// The cost of telling one request's record from another's is a small number of
/// reads, wherever in the longest history the record's transition lies.
#[tokio::test(start_paused = true)]
async fn a_long_history_costs_a_signal_few_reads() -> Result<()> {
    const HOLDERS: i64 = 48;
    let (repo, store, call, key) = setup(Held::Nothing).await?;
    let mut own = Vec::new();
    for holder in 0..HOLDERS {
        let room = LONGEST - 2 * HOLDERS - existing(&store, key).await?.last_event_id;
        own.push(lengthen(&store, key, room / (HOLDERS - holder)).await?);
        let id = format!("held-{holder}");
        commit_recorded(&store, key, attach(&id, call.now), &id).await?;
    }
    let length = existing(&store, key).await?.last_event_id;
    assert!((LONGEST - 2 * HOLDERS..=LONGEST - HOLDERS).contains(&length));

    let caller = runtime(repo.clone());
    calls(&repo);
    let mut most = 0;
    for holder in 0..HOLDERS {
        let id = format!("held-{holder}");
        let answer = send_id(&caller, &call, None, &id).await?;
        assert!(matches!(answer, CommitResult::Applied { .. }), "{id}");
        let reads = check(&calls(&repo));
        assert!(reads.len() <= MOST_READS, "{id}: {reads:?}");
        assert!(!reads.contains(&"read_history"), "{id}: {reads:?}");
        most = most.max(reads.len());

        // Its repeat finds the record that names it.
        let answer = send_id(&caller, &call, None, &id).await?;
        assert_eq!(answer, CommitResult::Duplicate, "{id}");
        assert_eq!(check(&calls(&repo)), ["lookup_request_dedupe"], "{id}");
    }
    assert_eq!(most, MOST_READS, "the stated number must be reached");
    // A repeat of a signal that the run recorded under the client's ID.
    for id in own {
        let answer = send_id(&caller, &call, None, &id).await?;
        assert_eq!(answer, CommitResult::Duplicate, "{id}");
        let reads = check(&calls(&repo));
        assert!(reads.len() <= MOST_READS, "{id}: {reads:?}");
    }
    let state = existing(&store, key).await?;
    assert_eq!(state.last_event_id, length + HOLDERS);
    Ok(())
}

/// Another commit that lands while the run is asked costs no second search.
#[tokio::test(start_paused = true)]
async fn a_commit_during_the_check_costs_a_long_history_no_more_reads() -> Result<()> {
    for before in ["history_event_sequence", "read_history_batch"] {
        let (repo, store, call, key) = setup(Held::Nothing).await?;
        lengthen(&store, key, LONGEST / 3).await?;
        commit_recorded(&store, key, attach(ID, call.now), ID).await?;
        lengthen(&store, key, LONGEST / 2).await?;
        let caller = runtime(repo.clone());
        let racing = store.clone();
        let now = call.now;
        repo.race_read(before, async move {
            let run = racing.load_run(key).await?;
            commit(&racing, run, attach("other", now)).await?;
            Ok(())
        });
        let length = existing(&store, key).await?.last_event_id;
        assert_eq!(send(&caller, &call, Route::Signal, key).await?, Some(true));
        assert!(repo.read_race.lock().expect("poisoned").is_none());
        let reads = check(&calls(&repo));
        assert!(reads.len() <= MOST_READS, "{before}: {reads:?}");
        assert_eq!(signals(&store, key).await?, 1, "{before}");
        let state = existing(&store, key).await?;
        assert_eq!(state.last_event_id, length + 2, "{before}");
    }
    Ok(())
}

/// Two copies of a signal arrive together at a run whose start used their ID.
/// One commits after the other has searched the run and before it commits.
#[tokio::test(start_paused = true)]
async fn racing_copies_of_a_signal_are_delivered_once() -> Result<()> {
    for closes in [false, true] {
        let (repo, store, call, key) = setup(Held::Start).await?;
        let (racing, copy) = (store.clone(), call.clone());
        repo.race_read("read_history_batch", async move {
            let other = runtime(Arc::new(ExplorationRepo {
                inner: racing.clone(),
                ..Default::default()
            }));
            assert_eq!(send(&other, &copy, Route::Signal, key).await?, Some(true));
            if closes {
                close(&racing, key, copy.now).await?;
            }
            Ok(())
        });
        let caller = runtime(repo.clone());
        let run_id = existing(&store, key).await?.run_id;
        // The run's refusal, once it has closed, doesn't hide the copy.
        let answer = send_id(&caller, &call, Some(run_id), ID).await?;
        assert_eq!(answer, CommitResult::Duplicate, "closes={closes}");
        assert!(repo.read_race.lock().expect("poisoned").is_none());
        assert_eq!(signals(&store, key).await?, 1, "closes={closes}");
    }
    Ok(())
}

/// A run that closes between the two submissions answers as any closed run does.
#[tokio::test(start_paused = true)]
async fn run_that_closes_between_the_submissions_refuses_the_signal() -> Result<()> {
    for route in ROUTES {
        let (repo, store, call, key) = setup(Held::Start).await?;
        let racing = store.clone();
        let now = call.now;
        repo.race_read("read_history_batch", async move {
            close(&racing, key, now).await
        });
        let caller = runtime(repo.clone());
        match route {
            Route::Signal => {
                let error = send(&caller, &call, route, key)
                    .await
                    .expect_err("the run has closed");
                assert!(is_closed_refusal(&error), "{error:#}");
            }
            // It meets the policies again, and they let it start a run.
            Route::SignalWithStart => {
                let answer = Box::pin(caller.signal_with_start_workflow(call.clone())).await?;
                let SignalWithStartResult::Started { run_key, .. } = answer else {
                    panic!("unexpected {answer:?}")
                };
                assert_ne!(run_key, key);
                assert_eq!(signals(&store, run_key).await?, 1);
            }
        }
        assert!(repo.read_race.lock().expect("poisoned").is_none());
        assert_eq!(signals(&store, key).await?, 0, "{route:?}");
        assert!(!existing(&store, key).await?.is_open(), "{route:?}");
    }
    Ok(())
}

/// A run can be deleted while it is asked for the signal, before or after the purge
/// has removed the rest of its rows. The call answers as for a run that is gone, and
/// a signal-with-start then meets the policies again and starts a run
/// (`common/persistence/execution_manager.go:474-481`;
/// `service/history/api/signalwithstartworkflow/api.go:35-52 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn run_deleted_during_the_check_is_not_found() -> Result<()> {
    for before in [
        "lookup_request_dedupe",
        "history_event_sequence",
        "read_history_batch",
        "read_history",
    ] {
        for purge_inline in [false, true] {
            for route in ROUTES {
                // Only a closed run whose record another run took over is read
                // from its start, and a signal-with-start never asks a closed run.
                let taken_over = before == "read_history";
                if taken_over && matches!(route, Route::SignalWithStart) {
                    continue;
                }
                let case = format!("{before} purge={purge_inline} {route:?}");
                let (repo, store, call, key) = setup(Held::Start).await?;
                let run_id = existing(&store, key).await?.run_id;
                if taken_over {
                    close(&store, key, call.now).await?;
                    let later = RunId::new();
                    commit_winner(store.clone(), call.clone(), later, None, Holding::Start).await?;
                }
                let (racing, now) = (store.clone(), call.now);
                repo.race_read(before, async move {
                    let other = runtime(Arc::new(ExplorationRepo {
                        inner: racing,
                        ..Default::default()
                    }));
                    // Deleting a closed run submits nothing that would wait for this
                    // node to take its shard.
                    other.ready().await?;
                    let request = DeleteWorkflowRequest {
                        request: context("delete", now),
                        now,
                        purge_inline,
                    };
                    Box::pin(other.delete_workflow(key, request)).await?;
                    Ok(())
                });
                let caller = runtime(repo.clone());
                let error = match route {
                    Route::Signal => send_id(&caller, &call, Some(run_id), ID).await.err(),
                    Route::SignalWithStart => send(&caller, &call, route, key).await.err(),
                }
                .unwrap_or_else(|| panic!("{case}: the run is gone"));
                assert!(repo.read_race.lock().expect("poisoned").is_none(), "{case}");
                match route {
                    Route::Signal => assert!(
                        matches!(
                            error.downcast_ref::<KernelRejected>(),
                            Some(KernelRejected(tokeira_kernel::Reject::MissingRun))
                        ),
                        "{case}: {error:#}"
                    ),
                    // The edge repeats the call on this answer.
                    Route::SignalWithStart => {
                        assert!(error.is::<CurrentRunChanged>(), "{case}: {error:#}");
                        let again =
                            Box::pin(caller.signal_with_start_workflow(call.clone())).await?;
                        assert!(
                            matches!(again, SignalWithStartResult::Started { .. }),
                            "{case}: {again:?}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

/// The second submission commits and its answer is lost: the caller's retry is
/// then a repeat.
#[tokio::test(start_paused = true)]
async fn retry_after_a_lost_second_answer_is_a_repeat() -> Result<()> {
    for route in ROUTES {
        for retry in ROUTES {
            for restarted in [false, true] {
                let case = format!("{route:?} {retry:?} restarted={restarted}");
                let (repo, store, call, key) = setup(Held::Start).await?;
                let mut caller = runtime(repo.clone());
                let losing = repo.clone();
                repo.race_read("read_history_batch", async move {
                    losing.lose_answer.store(true, Ordering::SeqCst);
                    Ok(())
                });
                let error = send(&caller, &call, route, key)
                    .await
                    .expect_err("the answer was lost");
                assert!(error.to_string().contains("injected loss"), "{error:#}");
                let once = existing(&store, key).await?;
                assert_eq!(signals(&store, key).await?, 1, "{case}");
                if restarted {
                    caller = runtime(repo.clone());
                }
                let second = send(&caller, &call, retry, key).await?;
                assert_ne!(second, Some(true), "{case}");
                assert_eq!(existing(&store, key).await?, once, "{case}");
            }
        }
    }
    Ok(())
}

/// A caller that gives up during the check has sent nothing yet. Its one deadline
/// covers both submissions, because it ends the whole call.
#[tokio::test(start_paused = true)]
async fn caller_that_gives_up_between_the_submissions_leaves_the_run_unchanged() -> Result<()> {
    for route in ROUTES {
        let (repo, store, call, key) = setup(Held::Start).await?;
        let before = existing(&store, key).await?;
        let caller = runtime(repo.clone());
        repo.race_read("read_history_batch", std::future::pending());
        let gave_up = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send(&caller, &call, route, key),
        )
        .await;
        assert!(gave_up.is_err(), "{route:?}");
        assert!(repo.read_race.lock().expect("poisoned").is_none());
        assert_eq!(existing(&store, key).await?, before, "{route:?}");
        let retried = send(&caller, &call, route, key).await?;
        assert_ne!(retried, Some(false), "{route:?}");
        assert_eq!(signals(&store, key).await?, 1, "{route:?}");
    }
    Ok(())
}

/// v1.32.0 looks an ID up only if the signal has one
/// (`service/history/api/signalworkflow/api.go:45, 87 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn signals_without_a_request_id_are_all_delivered() -> Result<()> {
    let (repo, _, call, _) = setup(Held::Cancel).await?;
    let caller = runtime(repo);
    for sent in 1..=3 {
        let answer = send_id(&caller, &call, None, "").await?;
        assert_eq!(applied_state(&answer).signal_count, sent);
    }
    Ok(())
}
