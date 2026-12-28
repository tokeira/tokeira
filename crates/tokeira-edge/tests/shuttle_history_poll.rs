//! The real history long poll,
//! `WorkflowService::get_workflow_execution_history`, under `shuttle-tokio`.
//!
//! Where `shuttle_history_wait.rs` models the poll to compare the replaced and
//! current orders, this file runs the production poll loop itself, unmodified,
//! against a commit through the production `HistoryNotifyingRepository`. Builds
//! only with the crate's `shuttle` feature (`required-features` in `Cargo.toml`).
//!
//! # What is real
//!
//! The poll: interceptors, routing, run resolution, the history read, the
//! registry subscription, the second read and the bounded wait, exactly as
//! production runs them. The commit: the kernel's signal transition, committed
//! through `HistoryNotifyingRepository`, which notifies the registry only after
//! the store applies it. The store is the in-memory store.
//!
//! What is not: the lanes. `TokeiraRuntime::new` spawns its lane dispatchers
//! with real tokio, which needs a tokio runtime and would run outside Shuttle's
//! control. The poll never calls the runtime, so the service gets a runtime
//! whose every method is unreachable, and the commit applies the kernel
//! directly, as a lane would.
//!
//! # Time
//!
//! `shuttle-tokio` does not model time. The poll's bound, `timeout_at`, never
//! fires unless a test calls `tokio::time::trigger_timeouts`, and its deadline
//! (twenty seconds of real time) never passes within an execution. So a lost
//! wake-up shows as Shuttle's deadlock report, and the poll needs no model:
//! `unforced_timeout_never_fires` pins that down, and
//! `forced_timeout_takes_the_expiry_path` drives the expiry branch.
//!
//! # Reach
//!
//! Shuttle switches only at its own operations. Here those are the registry's
//! lock and watch channel, the namespace cache, spawns and the timeout. The
//! in-memory store's lock is real tokio, so each store read and each commit is
//! part of one step; Shuttle can still place the commit before, between or
//! after the poll's two reads, which is where this race lives. Production
//! stays on the current order (subscribe, read again, wait), so this file can
//! show the poll clean, not find the replaced order's race.
//!
//! A clean run says something only if the window is reachable. The
//! `NotifyThenCommit` mutant notifies before the store applies the signal; the
//! random scheduler and PCT at depth 3 find its lost wake-up within a few dozen
//! iterations, so the harness does reach between the poll's reads.

use std::{
    panic::{self, AssertUnwindSafe},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use anyhow::Result;
use async_trait::async_trait;
use http::HeaderMap;
use shuttle::{
    Config, FailurePersistence, Runner,
    scheduler::{PctScheduler, RandomScheduler, Scheduler},
};
use time::{Duration, OffsetDateTime};
use tokeira_edge::{
    EdgeInterceptors, EmptyVisibilityApi, HistoryNotifyingRepository, HistoryWaitRegistry,
    InMemoryExecutionResolver, InMemoryNamespaceCache, InMemoryOperatorApi, LocalOnlyRouter,
    LongPollGate, NamespaceCache, PendingQueryStore, PollerRegistry, ResolvedNamespace,
    WorkflowMutationOutcome, WorkflowRuntimeApi, WorkflowService,
    translate::GetWorkflowExecutionHistoryRequest,
};
use tokeira_kernel::{
    BasicKernel, CancelRequest, Command, HistoryEventKind, Kernel, LoadedRun, NexusResolution,
    ResetRequest, SignalRequest, StartRequest, TerminateRequest, Transition,
    WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    InMemoryBroker, PendingUpdateTransport, QueryResult, ResetWorkflowResult,
    SignalWithStartResult, StartWorkflowResult, UpdateLifecycleSnapshot, UpdateTransportResolution,
    UpdateWaitPolicy,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository, WriteFence};
use tokeira_types::{
    ActivityTaskToken, ExecutionRef, Memo, Payload, Payloads, QueueKey, RequestContext, RequestId,
    RunId, RunKey, SearchAttributes, TaskQueueName, WorkerIdentity, WorkflowId,
};
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKFLOW: &str = "shuttle-history-poll";
/// A fixed run keeps every execution identical apart from its schedule.
const RUN_ID: RunId = RunId(Uuid::from_u128(0x5487_7e57));

const ITERATIONS: usize = 2_000;
/// The mutant's failing order switches tasks twice by priority (poll, commit's
/// notify, poll's subscribe and second read, commit's store write), so PCT
/// needs depth 3: at depth 2 it found the mutant on none of 100 seeds.
const PCT_DEPTH: usize = 3;

/// What runs alongside the poll.
#[derive(Clone, Copy, Debug)]
enum Alongside {
    /// A commit that appends a signal event and notifies.
    Commit,
    /// The same signal, notified *before* the store applies it: the mistake
    /// `HistoryNotifyingRepository` exists to prevent. A poll can subscribe and
    /// read again between the two and miss the event for good. This mutant
    /// checks that the harness reaches the window it claims to cover.
    NotifyThenCommit,
    /// A task that forces every timeout to expire.
    ForcedTimeout,
    /// Nothing: the poll waits for a wake that never comes.
    Nothing,
}

fn scenario(alongside: Alongside) -> impl Fn() + Send + Sync + 'static {
    move || {
        let store = Arc::new(InMemoryStore::default());
        let start = start_request();
        let run_key = start.run_key;
        shuttle::future::block_on(async {
            let started = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(start))
                .expect("start applies");
            store
                .commit_transition(run_key, started, WriteFence::Unfenced)
                .await
                .expect("start commits");
        });
        let waits = HistoryWaitRegistry::default();
        let repo = Arc::new(HistoryNotifyingRepository::new(
            Arc::clone(&store),
            waits.clone(),
        ));
        let service = shuttle::future::block_on(service(repo.clone(), waits.clone()));

        // A following client first reads what exists; its token marks the last
        // event it has seen. This read finds events, so it never waits.
        let seen = shuttle::future::block_on(
            service.get_workflow_execution_history(&HeaderMap::new(), request(Vec::new())),
        )
        .expect("first page");
        assert!(!seen.history.is_empty());

        let task = match alongside {
            Alongside::Commit => Some(tokio::spawn(signal(repo, run_key))),
            Alongside::NotifyThenCommit => {
                Some(tokio::spawn(notify_then_commit(store, waits, run_key)))
            }
            Alongside::ForcedTimeout => Some(tokio::spawn(async {
                tokio::time::trigger_timeouts(|_| true);
            })),
            Alongside::Nothing => None,
        };
        let page = shuttle::future::block_on(service.get_workflow_execution_history(
            &HeaderMap::new(),
            request(seen.next_page_token.clone()),
        ))
        .expect("waiting page");
        if let Some(task) = task {
            shuttle::future::block_on(task).expect("concurrent task");
        }
        match alongside {
            // No timeout fires, so the only way out of the wait is the commit's
            // wake, and the page carries the signal.
            Alongside::Commit | Alongside::NotifyThenCommit => {
                assert!(page.history.iter().any(|event| matches!(
                    event.kind,
                    HistoryEventKind::WorkflowExecutionSignaled { .. }
                )))
            }
            // Expiry answers empty with the same live token.
            Alongside::ForcedTimeout => {
                assert!(page.history.is_empty());
                assert_eq!(page.next_page_token, seen.next_page_token);
            }
            Alongside::Nothing => unreachable!("an unforced wait without a wake never returns"),
        }
    }
}

async fn signal(repo: Arc<HistoryNotifyingRepository<InMemoryStore>>, run_key: RunKey) {
    let transition = signal_transition(repo.as_ref(), run_key).await;
    let result = repo
        .commit_transition(run_key, transition, WriteFence::Unfenced)
        .await
        .expect("signal commits");
    assert!(matches!(result, CommitResult::Applied { .. }));
}

async fn notify_then_commit(
    store: Arc<InMemoryStore>,
    waits: HistoryWaitRegistry,
    run_key: RunKey,
) {
    let transition = signal_transition(store.as_ref(), run_key).await;
    let last_event_id = transition
        .history_events
        .last()
        .map(|event| event.event_id)
        .expect("a signal appends an event");
    waits.notify(run_key, last_event_id).await;
    let result = store
        .commit_transition(run_key, transition, WriteFence::Unfenced)
        .await
        .expect("signal commits");
    assert!(matches!(result, CommitResult::Applied { .. }));
}

async fn signal_transition(repo: &impl RunRepository, run_key: RunKey) -> Transition {
    let loaded = repo.load_run(run_key).await.expect("run loads");
    let now = OffsetDateTime::now_utc();
    BasicKernel
        .apply(
            loaded,
            Command::Signal(SignalRequest {
                signal_name: "nudge".to_string(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: request_context("signal", now),
                now,
            }),
        )
        .expect("signal applies")
}

async fn service(
    repo: Arc<HistoryNotifyingRepository<InMemoryStore>>,
    waits: HistoryWaitRegistry,
) -> WorkflowService {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        // `default` keeps its fixed ID; `active` would give a random one that the
        // run started below could not name.
        .insert(ResolvedNamespace::default())
        .await
        .expect("namespace");
    WorkflowService::new_with_history_wait_registry(
        Arc::new(NoRuntime),
        Arc::new(InMemoryExecutionResolver::default()),
        Arc::new(EmptyVisibilityApi),
        repo,
        Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
        namespaces.clone(),
        Arc::new(EdgeInterceptors::permissive(namespaces)),
        PollerRegistry::default(),
        PendingQueryStore::default(),
        InMemoryBroker::default(),
        LongPollGate::new(None),
        Arc::new(LocalOnlyRouter),
        waits,
    )
}

fn request(next_page_token: Vec<u8>) -> GetWorkflowExecutionHistoryRequest {
    GetWorkflowExecutionHistoryRequest {
        namespace: NAMESPACE.to_string(),
        workflow_id: WORKFLOW.to_string(),
        run_id: Some(RUN_ID.0.to_string()),
        maximum_page_size: 0,
        wait_new_event: true,
        // HISTORY_EVENT_FILTER_TYPE_ALL_EVENT.
        history_event_filter_type: 1,
        next_page_token,
        caller_deadline: None,
    }
}

fn request_context(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.to_string()),
        caller_identity: None,
        principal: None,
        received_at: now,
    }
}

fn start_request() -> StartRequest {
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let workflow_id = WorkflowId(WORKFLOW.to_string());
    let now = OffsetDateTime::now_utc();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(namespace_id, &workflow_id, RUN_ID),
        namespace_id,
        workflow_id,
        run_id: RUN_ID,
        workflow_type: tokeira_types::WorkflowType("example".to_string()),
        task_queue: TaskQueueName("workflow-q".to_string()),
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
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(RUN_ID),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: request_context("start", now),
        now,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

#[test]
fn real_poll_keeps_the_wakeup_random() {
    shuttle::check_random(scenario(Alongside::Commit), ITERATIONS);
}

#[test]
fn real_poll_keeps_the_wakeup_pct() {
    shuttle::check_pct(scenario(Alongside::Commit), ITERATIONS, PCT_DEPTH);
}

#[test]
fn forced_timeout_takes_the_expiry_path() {
    shuttle::check_random(scenario(Alongside::ForcedTimeout), ITERATIONS);
}

#[test]
#[should_panic(expected = "deadlock")]
fn random_finds_notify_before_commit() {
    shuttle::check_random(scenario(Alongside::NotifyThenCommit), ITERATIONS);
}

#[test]
#[should_panic(expected = "deadlock")]
fn pct_finds_notify_before_commit() {
    shuttle::check_pct(scenario(Alongside::NotifyThenCommit), ITERATIONS, PCT_DEPTH);
}

/// Without a commit or a forced expiry the poll's bound never fires, so the
/// only way out of the wait is a wake. A lost wake-up therefore deadlocks.
#[test]
#[should_panic(expected = "deadlock")]
fn unforced_timeout_never_fires() {
    shuttle::check_random(scenario(Alongside::Nothing), 1);
}

// ---------------------------------------------------------------------------
// How fast each scheduler finds each race. Run on demand:
//   cargo nextest run -p tokeira-edge --features shuttle \
//     --test shuttle_history_poll --run-ignored only --no-capture
// ---------------------------------------------------------------------------

const MEASURE_SEEDS: u64 = 100;
/// Smaller than the model's budget: an execution here costs about 0.3 ms, and a
/// seed that never finds spends all of it.
const MEASURE_BUDGET: usize = 2_000;

/// Iterations up to and including the first deadlock, if any, and the time taken.
fn iterations_to_deadlock<S: Scheduler + 'static>(
    scheduler: S,
    alongside: Alongside,
) -> (Option<usize>, usize, std::time::Duration) {
    let iterations = Arc::new(AtomicUsize::new(0));
    let counted = {
        let iterations = Arc::clone(&iterations);
        let run = scenario(alongside);
        move || {
            iterations.fetch_add(1, Ordering::Relaxed);
            run();
        }
    };
    let mut config = Config::new();
    config.failure_persistence = FailurePersistence::None;
    let started = Instant::now();
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        Runner::new(scheduler, config).run(counted);
    }));
    let elapsed = started.elapsed();
    let iterations = iterations.load(Ordering::Relaxed);
    let found = outcome.err().map(|payload| {
        let text = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(text.contains("deadlock"), "unexpected failure: {text}");
        iterations
    });
    (found, iterations, elapsed)
}

fn measure<S: Scheduler + 'static>(label: &str, make: impl Fn(u64) -> S, alongside: Alongside) {
    let mut found = Vec::new();
    let mut total = 0;
    let mut elapsed = std::time::Duration::ZERO;
    for seed in 0..MEASURE_SEEDS {
        let (at, iterations, took) = iterations_to_deadlock(make(seed), alongside);
        found.extend(at);
        total += iterations;
        elapsed += took;
    }
    found.sort_unstable();
    let at = |p: usize| found.get((found.len() * p / 100).min(found.len().saturating_sub(1)));
    let each = elapsed / u32::try_from(total.max(1)).expect("iterations fit u32");
    // Measurement output for an on-demand run; nothing parses it.
    #[allow(clippy::print_stderr)]
    {
        eprintln!(
            "{label:<34} found {:>3}/{MEASURE_SEEDS} | iterations to find min {:?} p50 {:?} p90 \
             {:?} max {:?} | {total} iterations in {elapsed:.2?} ({each:.1?} each)",
            found.len(),
            found.first(),
            at(50),
            at(90),
            found.last(),
        );
    }
}

// One test per scheduler, so each stays inside nextest's per-test timeout.
#[test]
#[ignore = "measures each scheduler's search; run on demand"]
fn measure_real_poll_random() {
    // Every failure here is expected; Shuttle's own two-line notice still prints.
    panic::set_hook(Box::new(|_| {}));
    measure(
        "notify before commit / random",
        |seed| RandomScheduler::new_from_seed(seed, MEASURE_BUDGET),
        Alongside::NotifyThenCommit,
    );
    // The production commit path, for cost per execution; expected clean.
    let (found, iterations, took) = iterations_to_deadlock(
        RandomScheduler::new_from_seed(0, MEASURE_BUDGET),
        Alongside::Commit,
    );
    assert_eq!(found, None);
    #[allow(clippy::print_stderr)]
    {
        eprintln!(
            "commit through the repository / random: clean, {iterations} iterations in {took:.2?}"
        );
    }
}

#[test]
#[ignore = "measures each scheduler's search; run on demand"]
fn measure_real_poll_pct_d2() {
    panic::set_hook(Box::new(|_| {}));
    measure(
        "notify before commit / pct d2",
        |seed| PctScheduler::new_from_seed(seed, 2, MEASURE_BUDGET),
        Alongside::NotifyThenCommit,
    );
}

#[test]
#[ignore = "measures each scheduler's search; run on demand"]
fn measure_real_poll_pct_d3() {
    panic::set_hook(Box::new(|_| {}));
    measure(
        "notify before commit / pct d3",
        |seed| PctScheduler::new_from_seed(seed, 3, MEASURE_BUDGET),
        Alongside::NotifyThenCommit,
    );
}

/// The history poll never calls the runtime; every method is unreachable.
#[derive(Debug)]
struct NoRuntime;

#[async_trait]
impl WorkflowRuntimeApi for NoRuntime {
    async fn resolve_nexus_operation(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _expected_attempt: Option<u32>,
        _resolution: NexusResolution,
    ) -> Result<bool> {
        unreachable!()
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _requested_event_id: i64,
        _expected_attempt: u32,
        _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        unreachable!()
    }

    async fn start_workflow(&self, _req: StartRequest) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn start_workflow_with_policy(&self, _req: StartRequest) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        _req: StartRequest,
        _completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn signal_with_start_workflow(
        &self,
        _req: tokeira_kernel::SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        unreachable!()
    }

    async fn signal_workflow(
        &self,
        _run_key: RunKey,
        _req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_workflow_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
        unreachable!()
    }

    async fn complete_workflow_task(
        &self,
        _req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_activity_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
        unreachable!()
    }

    async fn complete_activity_task(
        &self,
        _token: ActivityTaskToken,
        _result: Payloads,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn fail_activity_task(
        &self,
        _token: ActivityTaskToken,
        _failure: Payload,
        _failure_classification: tokeira_runtime::retry::ActivityFailure,
        _last_heartbeat_details: Option<Payloads>,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<()> {
        unreachable!()
    }

    async fn record_activity_heartbeat(
        &self,
        _token: ActivityTaskToken,
        _details: Option<Payloads>,
        _identity: Option<WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        unreachable!()
    }

    async fn terminate_workflow(
        &self,
        _run_key: RunKey,
        _req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn cancel_workflow(
        &self,
        _run_key: RunKey,
        _req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn reset_workflow(
        &self,
        _execution: ExecutionRef,
        _req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        unreachable!()
    }

    async fn query_workflow(
        &self,
        _execution: ExecutionRef,
        _query_type: String,
        _query_args: Payloads,
        _reject_condition: tokeira_proto::enums::QueryRejectCondition,
        _timeout: std::time::Duration,
    ) -> Result<QueryResult> {
        unreachable!()
    }

    async fn update_workflow(
        &self,
        _execution: ExecutionRef,
        _update_id: String,
        _update_name: String,
        _input: Payloads,
        _request: RequestContext,
        _timeout: std::time::Duration,
        _wait_policy: UpdateWaitPolicy,
        _request_bytes: u64,
    ) -> Result<UpdateLifecycleSnapshot> {
        unreachable!()
    }

    async fn pending_update_transports(
        &self,
        _run_key: RunKey,
        _include_sent: bool,
    ) -> Result<Vec<PendingUpdateTransport>> {
        unreachable!()
    }

    async fn resolve_update_transport(
        &self,
        _run_key: RunKey,
        _update_id: String,
        _resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        unreachable!()
    }

    async fn peek_update_info(
        &self,
        _run_key: RunKey,
        _update_id: String,
    ) -> Result<Option<(String, Payloads)>> {
        unreachable!()
    }
}
