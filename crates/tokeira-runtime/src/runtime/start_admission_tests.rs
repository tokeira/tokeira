//! Start admission at the client new-run points (`load-driven-admission`).
//!
//! Each case seeds one workflow-id state, then copies the store twice: one
//! copy serves a runtime whose start limit refuses every start, the other a
//! runtime with admission off. The same call goes to both.

use std::sync::atomic::Ordering;

use proptest::prelude::*;
use tokeira_storage::{InMemoryStore, WriteFence};

use super::{
    repair_tests::{Point, Repo, signal_start},
    timer_deadline_tests::fixture_on,
    *,
};
use crate::{
    admission::{StartCall, StartLimit, StartRefusedForLoad},
    test_clock::TestClock,
};

const EXISTING_REQUEST: &str = "existing-start";
const CALL_REQUEST: &str = "call-start";

#[derive(Clone, Copy, Debug)]
enum Existing {
    Absent,
    Running,
    Closed(ExecutionStatus),
}

#[derive(Clone, Copy, Debug)]
enum Call {
    Start,
    SignalWithStart,
    UpdateWithStart,
}

fn existing() -> impl Strategy<Value = Existing> {
    prop_oneof![
        Just(Existing::Absent),
        Just(Existing::Running),
        prop::sample::select(vec![
            ExecutionStatus::Completed,
            ExecutionStatus::Failed,
            ExecutionStatus::Cancelled,
            ExecutionStatus::Terminated,
            ExecutionStatus::TimedOut,
        ])
        .prop_map(Existing::Closed),
    ]
}

fn call() -> impl Strategy<Value = Call> {
    prop_oneof![
        Just(Call::Start),
        Just(Call::SignalWithStart),
        Just(Call::UpdateWithStart),
    ]
}

fn conflict_policy() -> impl Strategy<Value = WorkflowIdConflictPolicy> {
    prop_oneof![
        Just(WorkflowIdConflictPolicy::Fail),
        Just(WorkflowIdConflictPolicy::UseExisting),
        Just(WorkflowIdConflictPolicy::TerminateExisting),
    ]
}

fn reuse_policy() -> impl Strategy<Value = WorkflowIdReusePolicy> {
    prop_oneof![
        Just(WorkflowIdReusePolicy::AllowDuplicate),
        Just(WorkflowIdReusePolicy::AllowDuplicateFailedOnly),
        Just(WorkflowIdReusePolicy::RejectDuplicate),
        Just(WorkflowIdReusePolicy::TerminateIfRunning),
    ]
}

fn request(template: &StartRequest, request_id: &str) -> StartRequest {
    let mut request = template.clone();
    request.run_id = RunId::new();
    request.run_key = RunKey::derive(request.namespace_id, &request.workflow_id, request.run_id);
    request.original_execution_run_id = Some(request.run_id);
    request.request.request_id = RequestId(request_id.to_owned());
    request
}

/// Close the run as its workflow's close would leave it.
async fn close(
    store: &InMemoryStore,
    run_key: RunKey,
    status: ExecutionStatus,
    now: OffsetDateTime,
) {
    let LoadedRun::Existing(current) = store.load_run(run_key).await.expect("load") else {
        panic!("the seeded run exists");
    };
    let mut closed = current.clone();
    closed.status = status;
    closed.closed_at = Some(now);
    closed.transition_seq = current.transition_seq.next();
    let transition = Transition {
        expected_seq: current.transition_seq,
        next_state: closed,
        history_events: SmallVec::new(),
        event_principals: SmallVec::new(),
        request_dedupe_ops: SmallVec::new(),
        activity_ops: SmallVec::new(),
        timer_ops: SmallVec::new(),
        dispatch_ops: SmallVec::new(),
        events_numbered_at_close: 0,
        workflow_task_heartbeat_timed_out: false,
        growth_limits: None,
    };
    store
        .commit_transition(run_key, transition, WriteFence::Unfenced)
        .await
        .expect("close the seeded run");
}

/// The store's bytes after seeding `existing`, and the template every request
/// of the case is built from.
async fn seed(existing: Existing, clock: Arc<dyn Clock>) -> (Vec<u8>, StartRequest) {
    let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    let runtime = fixture_on(store.clone(), clock.clone()).await;
    let mut template = tests::sample_start_request(None, None);
    template.now = clock.now();
    template.request.received_at = template.now;
    if !matches!(existing, Existing::Absent) {
        let incumbent = request(&template, EXISTING_REQUEST);
        let run_key = incumbent.run_key;
        let started = runtime.start_workflow(incumbent).await.expect("seed start");
        assert!(matches!(started, CommitResult::Applied { .. }));
        if let Existing::Closed(status) = existing {
            close(&store, run_key, status, clock.now()).await;
        }
    }
    (store.snapshot().await.expect("snapshot"), template)
}

async fn restored(bytes: &[u8], clock: Arc<dyn Clock>) -> Arc<InMemoryStore> {
    let store = Arc::new(
        InMemoryStore::from_snapshot(bytes)
            .expect("restore")
            .with_clock(clock),
    );
    tokeira_storage::prepare_execution_placement(store.as_ref())
        .await
        .expect("placement");
    store
}

/// The call's answer as text: a result's debug form or an error's chain.
async fn answer<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    call: Call,
    request: StartRequest,
) -> std::result::Result<String, anyhow::Error> {
    match call {
        Call::Start => runtime
            .start_workflow_with_policy_refusing_new_run(request, 10, None)
            .await
            .map(|result| format!("{result:?}")),
        Call::SignalWithStart => runtime
            .signal_with_start_workflow_refusing_new_run(signal_start(request), None)
            .await
            .map(|result| format!("{result:?}")),
        Call::UpdateWithStart => {
            let update_request = request.request.clone();
            runtime
                .execute_multi_operation_refusing_new_run(
                    request,
                    "update".into(),
                    "handler".into(),
                    Payloads::default(),
                    update_request,
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    0,
                    NewRunRefusals::default(),
                )
                .await
                .map(|result| format!("{result:?}"))
        }
    }
}

fn refused_for_load(error: &anyhow::Error) -> bool {
    error.downcast_ref::<StartRefusedForLoad>().is_some()
        || matches!(
            error.downcast_ref::<MultiOperationError>(),
            Some(MultiOperationError::StartRefusedForLoad(_))
        )
}

fn text(answer: &std::result::Result<String, anyhow::Error>) -> String {
    match answer {
        Ok(result) => result.clone(),
        Err(error) => format!("error: {error:#}"),
    }
}

async fn case(
    existing: Existing,
    call: Call,
    conflict_policy: WorkflowIdConflictPolicy,
    reuse_policy: WorkflowIdReusePolicy,
    same_request_id: bool,
) -> std::result::Result<bool, TestCaseError> {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (bytes, template) = seed(existing, clock.clone()).await;
    let mut request = request(
        &template,
        if same_request_id {
            EXISTING_REQUEST
        } else {
            CALL_REQUEST
        },
    );
    request.conflict_policy = conflict_policy;
    request.reuse_policy = reuse_policy;

    let limit = Arc::new(StartLimit::new(true));
    limit.refuse_every_start_for_test();
    let limited_store = restored(&bytes, clock.clone()).await;
    let limited = fixture_on(limited_store.clone(), clock.clone())
        .await
        .with_start_limit(Some(limit));
    let open_store = restored(&bytes, clock.clone()).await;
    let open = fixture_on(open_store.clone(), clock.clone()).await;

    let before = limited_store.snapshot().await.expect("snapshot");
    let limited_answer = answer(&limited, call, request.clone()).await;
    let open_answer = answer(&open, call, request.clone()).await;

    // Admitted, the call creates a run exactly when its new run is stored.
    let creates_run = matches!(
        open_store.load_run(request.run_key).await.expect("load"),
        LoadedRun::Existing(_)
    );
    let refused = limited_answer.as_ref().is_err_and(refused_for_load);
    prop_assert_eq!(
        refused,
        creates_run,
        "{:?} / {:?}",
        text(&limited_answer),
        text(&open_answer)
    );
    if refused {
        prop_assert_eq!(limited_store.snapshot().await.expect("snapshot"), before);
    } else {
        prop_assert_eq!(text(&limited_answer), text(&open_answer));
    }
    Ok(refused)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: load-driven-admission, Property 9: Only a start that creates a run is refused, and a refusal writes nothing
    #[test]
    fn only_a_start_that_creates_a_run_is_refused_and_a_refusal_writes_nothing(
        existing in existing(),
        call in call(),
        conflict_policy in conflict_policy(),
        reuse_policy in reuse_policy(),
        same_request_id in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("tokio runtime")
            .block_on(case(existing, call, conflict_policy, reuse_policy, same_request_id))?;
    }

    // Feature: load-driven-admission, Property 16: A call takes one place
    #[test]
    fn a_call_takes_one_place(
        call in call(),
        running in any::<bool>(),
        lost_races in 0usize..=4,
        refused_commits in 0usize..=2,
        fails in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("tokio runtime")
            .block_on(one_place(call, running, lost_races, refused_commits, fails))?;
    }
}

/// Serve `call` from a store that makes it lose `lost_races` and refuses
/// `refused_commits` of its commits, with one place left. With `running` the
/// call replaces a running workflow. With `fails` a commit fails outright and
/// ends the call.
async fn one_place(
    call: Call,
    running: bool,
    lost_races: usize,
    refused_commits: usize,
    fails: bool,
) -> std::result::Result<(), TestCaseError> {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let existing = if running {
        Existing::Running
    } else {
        Existing::Absent
    };
    let (bytes, template) = seed(existing, clock.clone()).await;
    let mut request = request(&template, CALL_REQUEST);
    request.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
    let repo = Repo::with_inner((*restored(&bytes, clock.clone()).await).clone());
    repo.races_to_lose.store(lost_races, Ordering::SeqCst);
    // Replacing a running workflow is one commit of both runs. It has no other
    // way to be refused than a lost race, and no point where this store fails.
    let fails = fails && !running;
    if !running {
        repo.commits_to_refuse
            .store(refused_commits, Ordering::SeqCst);
    }
    if fails {
        *repo.fail.lock().expect("fail point") = Some(Point::Commit);
    }

    // The lowest limit's burst, all but one place of it taken, at a time the
    // clock never reaches: the bucket earns nothing during the test.
    let limit = Arc::new(StartLimit::new(true));
    let never = std::time::Duration::MAX;
    limit.set_for_test(never, 10.0);
    for _ in 0..9 {
        limit
            .admit_at(never, StartCall::StartWorkflowExecution)
            .expect("within the burst");
    }
    let runtime = fixture_on(Arc::new(repo), clock)
        .await
        .with_start_limit(Some(Arc::clone(&limit)));
    let before = limit.counts_since_tick_for_test();
    let answer = answer(&runtime, call, request).await;
    prop_assert_eq!(answer.is_err(), fails, "{}", text(&answer));
    prop_assert!(
        !answer.as_ref().is_err_and(refused_for_load),
        "{}",
        text(&answer)
    );
    let after = limit.counts_since_tick_for_test();
    prop_assert_eq!(after, (before.0 + 1, before.1));
    let next = limit.admit(StartCall::StartWorkflowExecution);
    prop_assert_eq!(next, Err(StartRefusedForLoad));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_engine_own_start_never_asks_the_limit() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    let limit = Arc::new(StartLimit::new(true));
    limit.refuse_every_start_for_test();
    let runtime = fixture_on(store, clock.clone())
        .await
        .with_start_limit(Some(limit));
    let mut template = tests::sample_start_request(None, None);
    template.now = clock.now();
    template.request.received_at = template.now;
    let started = runtime
        .start_workflow_with_policy(request(&template, CALL_REQUEST))
        .await
        .expect("an engine-own start is not refused");
    assert!(matches!(started, StartWorkflowResult::Started { .. }));
}

#[tokio::test(start_paused = true)]
async fn each_client_start_on_an_absent_id_is_refused() {
    for call in [Call::Start, Call::SignalWithStart, Call::UpdateWithStart] {
        let refused = case(
            Existing::Absent,
            call,
            WorkflowIdConflictPolicy::Fail,
            WorkflowIdReusePolicy::AllowDuplicate,
            false,
        )
        .await
        .expect("the property holds");
        assert!(refused, "{call:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_call_that_uses_a_running_workflow_is_not_refused() {
    for call in [Call::Start, Call::SignalWithStart, Call::UpdateWithStart] {
        let refused = case(
            Existing::Running,
            call,
            WorkflowIdConflictPolicy::UseExisting,
            WorkflowIdReusePolicy::AllowDuplicate,
            false,
        )
        .await
        .expect("the property holds");
        assert!(!refused, "{call:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn terminate_existing_is_refused_before_the_running_workflow_is_terminated() {
    let refused = case(
        Existing::Running,
        Call::Start,
        WorkflowIdConflictPolicy::TerminateExisting,
        WorkflowIdReusePolicy::AllowDuplicate,
        false,
    )
    .await
    .expect("the property holds");
    assert!(refused);
}
