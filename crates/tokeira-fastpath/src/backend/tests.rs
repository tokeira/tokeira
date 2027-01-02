//! The fast path as the edge meets it, on a store in memory and on Tokio's paused clock.

use std::{
    ops::Deref,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tokeira_kernel::{
    CompletionWorkflowTaskStart, ContinueAsNewAdvicePolicy, StartRequest, StickySpec,
    TerminateRequest, WorkflowCommand, WorkflowTaskCompletedRequest,
};
use tokeira_proto::enums::QueryRejectCondition;
use tokeira_runtime::{
    CompletionDeployment, QueryResult, StartWorkflowResult, StartedActivityTask,
    StartedWorkflowTask, WorkflowActivation,
};
use tokeira_storage::fast_path::{Append, Call, Fault, InMemoryFastPathStore, LOGS, Step as At};
use tokeira_types::{ExecutionStatus, QueueKey, TaskKind, TaskQueueName};
use tokio::{
    sync::watch,
    task::{JoinHandle, yield_now},
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    keeper::Keeper,
    record::Record,
    testing::{
        LONG, SHORT, Script, TAILS, TailBound, Turn, frames_of, residents_beside, turns,
        workflows::{
            self, NAMESPACE_ID, QUEUE, completion, kinds_of, payloads, request, run_key,
            signal_request, worker,
        },
    },
};

mod activities;
mod callbacks;
mod chains;
mod children;
mod clients;
mod closes;
mod completion;
mod cross_run;
mod large;
mod memory;
mod nexus;
mod polls;
mod queries;
mod restarts;
mod small;
mod stored;
mod update_with_start;
mod updates;
mod workload;

/// The workflow of most tests, and its run.
const WORKFLOW: &str = "fastpath-workflow";
const RUN: u128 = 2;
/// The queue that the one worker has for itself.
const STICKY: &str = "worker-sticky-queue";

/// The queue of workflows that are only there to be many.
const OTHERS: &str = "others-queue";

/// What [`Server::log_down`] says if no log can be reached.
const EVERY_LOG: u8 = u8::MAX;

/// The log of a workflow ID.
fn log_of(workflow_id: &str) -> u8 {
    log_for(&NAMESPACE_ID.0.to_string(), workflow_id)
}

/// What memory calls a workflow ID.
fn hash_of(workflow_id: &str) -> IdHash {
    let namespace = NAMESPACE_ID.0.to_string();
    id_hash(&namespace, workflow_archetype(), workflow_id)
}

/// `count` workflow IDs whose runs are all in `log`.
fn ids_in(log: u8, count: usize) -> Vec<String> {
    let ids = (0..).map(|n| format!("workflow-{n}"));
    ids.filter(|id| log_of(id) == log).take(count).collect()
}

type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// A clock that begins now and goes on with Tokio's. It goes on through a restart.
fn clock() -> Clock {
    let (began, instant) = (OffsetDateTime::now_utc(), Instant::now());
    Arc::new(move || {
        let now = began + instant.elapsed();
        i64::try_from(now.unix_timestamp_nanos()).unwrap()
    })
}

/// Let `time` pass. The clock goes on to the next deadline only once nobody has anything left to do,
/// so all that is due by then happens at its own time. Whoever waits for something that the server
/// does on its own uses [`Server::until`].
async fn time_passes(time: Duration) {
    sleep(time).await;
    turns().await;
}

/// What has happened should not happen again. Pass the time of the longest pause before another
/// attempt, which is ten seconds ([`Pauses`]), and more, so that a second one would have come.
///
/// [`Pauses`]: crate::pauses::Pauses
async fn nothing_follows() {
    time_passes(Duration::from_secs(20)).await;
}

/// Let everybody go on until `holds`, and no time pass. `what` says what that is. This is for what
/// a server does without a call to its store, which [`Server::until`] looks after.
async fn soon(what: &str, holds: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if holds() {
            return;
        }
        yield_now().await;
    }
    panic!("{what} never comes");
}

/// Wait until somebody waits for a name that [`SlowNames`] with the receiver of `names` doesn't
/// give yet.
async fn looks_for_a_name(names: &watch::Sender<bool>) {
    soon("the look for a name", || names.receiver_count() > 1).await;
}

/// A registry of namespaces that answers only while it is told to.
struct SlowNames(watch::Receiver<bool>);

#[async_trait]
impl NexusNamespaceResolver for SlowNames {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        self.0.clone().wait_for(|answers| *answers).await?;
        Ok(Some("fast".into()))
    }
}

/// A registry of namespaces that loses each question that comes while it isn't told to answer.
struct LostNames(watch::Receiver<bool>);

#[async_trait]
impl NexusNamespaceResolver for LostNames {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        if !*self.0.borrow() {
            std::future::pending::<()>().await;
        }
        Ok(Some("fast".into()))
    }
}

/// Ask [`WORKFLOW`] something, and wait ten seconds for the answer.
async fn query(fast: Arc<FastPath>) -> Result<QueryResult> {
    fast.query(
        run_key(WORKFLOW, RUN),
        "state".into(),
        payloads("args"),
        QueryRejectCondition::None,
        Duration::from_secs(10),
    )
    .await
}

/// Whether `append` has a change of `run`.
fn changes(append: &Append<'_>, run: RunKey) -> bool {
    let frames = frames_of(append.segments);
    let of_run = |frame| matches!(Record::read(frame), Ok(Record::Change(it)) if it.run == run);
    frames.iter().any(|frame| of_run(frame))
}

/// A server with the fast path, and what the edge shares with it.
struct Server {
    /// For how many bytes and segments it has room in a tail.
    tail: TailBound,
    fast: Arc<FastPath>,
    store: InMemoryFastPathStore,
    /// Whether the store can't be reached at the moment.
    down: Arc<AtomicBool>,
    /// The log that can't be reached at the moment, or [`EVERY_LOG`], or [`LOGS`] if there is none.
    /// The rows beside the logs can be read, so a start finds out that its workflow ID is free.
    log_down: Arc<AtomicU8>,
    /// Whether the store can't be reached any more once it has written something.
    loses_an_answer: Arc<AtomicBool>,
    /// Whether the answer to the next write gets lost. The store can be reached all the same.
    loses_only_an_answer: Arc<AtomicBool>,
    /// Whether an append is on its way for ten milliseconds, so that others come in between.
    takes_time: Arc<AtomicBool>,
    /// How many of the next appends the store refuses.
    refuses: Arc<AtomicUsize>,
    /// The one run whose changes the store refuses at the moment, if there is one.
    refused_run: Arc<Mutex<Option<RunKey>>>,
    /// Whether this server has the claim of the node. If not, another one can have its logs.
    holds: Arc<AtomicBool>,
    /// How often this server has called it.
    calls: Arc<AtomicUsize>,
    /// How many of these calls were for the row of a workflow ID, and how many for a run.
    reads: Arc<[AtomicUsize; 2]>,
    /// Whether the store says nothing to these at the moment. Those that it gets then are never
    /// answered.
    silent: Arc<[AtomicBool; 2]>,
    /// Changes whenever a call of this server gets on.
    steps: Arc<watch::Sender<()>>,
    clock: Clock,
    queries: BufferedQueryRegistry,
    waits: HistoryWaitRegistry,
}

impl Deref for Server {
    type Target = Arc<FastPath>;

    fn deref(&self) -> &Self::Target {
        &self.fast
    }
}

impl Server {
    fn new() -> Self {
        Self::on(InMemoryFastPathStore::default(), clock())
    }

    /// [`Self::new`], with room for so much in its tails.
    fn of(tail: TailBound) -> Self {
        Self::keeps(tail, InMemoryFastPathStore::default(), clock(), |_| {})
    }

    /// One that has begun to open what `store` has.
    fn on(store: InMemoryFastPathStore, clock: Clock) -> Self {
        Self::with(store, clock, |_| {})
    }

    /// [`Self::on`], with something else in its configuration.
    fn with(
        store: InMemoryFastPathStore,
        clock: Clock,
        change: impl FnOnce(&mut FastPathConfig),
    ) -> Self {
        Self::keeps(LONG, store, clock, change)
    }

    /// One whose tails have room for so many bytes and segments.
    fn keeps(
        tail: TailBound,
        store: InMemoryFastPathStore,
        clock: Clock,
        change: impl FnOnce(&mut FastPathConfig),
    ) -> Self {
        let calls = Arc::<AtomicUsize>::default();
        let (down, loses_an_answer) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let (is_down, count) = (down.clone(), calls.clone());
        let reads = Arc::<[AtomicUsize; 2]>::default();
        let counts = reads.clone();
        let silent = Arc::<[AtomicBool; 2]>::default();
        let says_nothing = silent.clone();
        let loses = loses_an_answer.clone();
        let loses_only_an_answer = Arc::<AtomicBool>::default();
        let loses_only = loses_only_an_answer.clone();
        let takes_time = Arc::<AtomicBool>::default();
        let slow = takes_time.clone();
        let refuses = Arc::<AtomicUsize>::default();
        let to_refuse = refuses.clone();
        let refused_run = Arc::<Mutex<Option<RunKey>>>::default();
        let not_of = refused_run.clone();
        let holds = Arc::new(AtomicBool::new(true));
        let claim = holds.clone();
        let log_down = Arc::new(AtomicU8::new(LOGS));
        let down_log = log_down.clone();
        let steps = Arc::new(watch::Sender::new(()));
        let gets_on = steps.clone();
        let faults = Script(move |call: Call<'_>, step| -> Turn {
            gets_on.send_replace(());
            let mut is_silent = false;
            if step == At::Sent {
                count.fetch_add(1, Ordering::Relaxed);
                let row = match call {
                    Call::LastRuns(_) => Some(0),
                    Call::Run(_) => Some(1),
                    _ => None,
                };
                if let Some(row) = row {
                    counts[row].fetch_add(1, Ordering::Relaxed);
                    is_silent = says_nothing[row].load(Ordering::Relaxed);
                }
            }
            if step == At::Written && loses.swap(false, Ordering::Relaxed) {
                is_down.store(true, Ordering::Relaxed);
            }
            let is_append = matches!(call, Call::Append(_));
            let is_written = is_append && step == At::Written;
            let mut lost = is_written && loses_only.swap(false, Ordering::Relaxed);
            if let Call::Append(Append { log, .. }) | Call::Segments { log, .. } = call {
                lost |= [log, EVERY_LOG].contains(&down_log.load(Ordering::Relaxed));
            }
            let on_its_way = step == At::Sent && is_append;
            let takes = on_its_way && slow.load(Ordering::Relaxed);
            let one_less = |left: usize| left.checked_sub(1);
            let mut refused = on_its_way
                && to_refuse
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, one_less)
                    .is_ok();
            if let (Call::Append(append), Some(run)) = (&call, *not_of.lock().unwrap()) {
                refused |= step == At::Sent && changes(append, run);
            }
            let is_down = is_down.clone();
            Box::pin(async move {
                if is_silent {
                    std::future::pending::<()>().await;
                }
                if takes {
                    sleep(Duration::from_millis(10)).await;
                }
                if refused {
                    return Some(Fault::Refused);
                }
                (lost || is_down.load(Ordering::Relaxed)).then_some(Fault::NoAnswer)
            })
        });
        let logs = Logs::new(
            Arc::new(store.with_faults(Arc::new(faults))),
            Arc::new(Keeper::with_bound(tail.0, tail.1)),
            residents_beside(tail),
            move || claim.load(Ordering::Relaxed),
        );
        let queries = BufferedQueryRegistry::default();
        let waits = HistoryWaitRegistry::default();
        let mut config = FastPathConfig {
            buffered_queries: queries.clone(),
            clock: Some(clock.clone()),
            ..FastPathConfig::default()
        };
        change(&mut config);
        let fast = FastPath::new(logs.clone(), config, waits.clone()).unwrap();
        logs.open();
        Self {
            tail,
            fast,
            store,
            down,
            log_down,
            loses_an_answer,
            loses_only_an_answer,
            takes_time,
            refuses,
            refused_run,
            holds,
            calls,
            reads,
            silent,
            steps,
            clock,
            queries,
            waits,
        }
    }

    /// Wait until `holds`, but not for ever. `what` says what that is.
    ///
    /// Nothing that a server does counts before the store has it. So this looks after each step of
    /// a call, once everybody has had a turn with what it brings.
    async fn until(&self, what: &str, holds: impl AsyncFn() -> bool) {
        let mut steps = self.steps.subscribe();
        let looks = async {
            loop {
                turns().await;
                if holds().await {
                    return;
                }
                steps.changed().await.expect("the server has the sender");
            }
        };
        let comes = timeout(Duration::from_secs(60), looks).await;
        assert!(comes.is_ok(), "{what} never comes");
    }

    /// Wait until `count` calls and closes of `workflow_id` are under way or wait for each other.
    async fn has_under_way(&self, workflow_id: &str, count: usize) {
        let under_way = || self.logs().residents().under_way(hash_of(workflow_id)) == count;
        soon("a call or a close", under_way).await;
    }

    /// Wait until the writer of `log` gets a change, after it has had `changes`.
    async fn sends_after(&self, log: u8, changes: usize) {
        soon("a change", || self.logs().sent(log) > changes).await;
    }

    /// Wait until this server calls its store again, after `calls` times.
    async fn calls_after(&self, calls: usize) {
        let calls_again = || self.calls.load(Ordering::Relaxed) > calls;
        soon("a call to the store", calls_again).await;
    }

    /// Wait until the store has written something and the server hasn't heard of it, as
    /// `loses_an_answer` wants it.
    async fn breaks_off(&self) {
        let is_down = async || self.down.load(Ordering::Relaxed);
        self.until("the end of the connection", is_down).await;
    }

    /// This server hangs, and another one takes its store over.
    fn replaced(self) -> Self {
        self.down.store(true, Ordering::Relaxed);
        Self::keeps(self.tail, self.store, self.clock, |_| {})
    }

    /// This server stops, and the next one takes its store.
    async fn restarted(self) -> Self {
        self.restarted_with(|_| {}).await
    }

    /// [`Self::restarted`], with something else in the configuration of the next one.
    async fn restarted_with(self, change: impl FnOnce(&mut FastPathConfig)) -> Self {
        self.logs().shut_down().await;
        let Self {
            tail,
            fast,
            store,
            clock,
            ..
        } = self;
        drop(fast);
        Self::keeps(tail, store, clock, change)
    }

    fn start_request(&self) -> StartRequest {
        workflows::start_request(WORKFLOW, RUN, self.now())
    }

    /// Send a start as a client does.
    async fn send(&self, start: StartRequest) -> Result<StartWorkflowResult> {
        self.fast.start(start, None, None).await
    }

    /// Start [`WORKFLOW`].
    async fn begin(&self) {
        let started = self.send(self.start_request()).await.unwrap();
        assert!(
            matches!(started, StartWorkflowResult::Started { .. }),
            "{started:?}"
        );
    }

    /// Poll a queue as a worker does.
    async fn poll_at(&self, queue: &str, wait: Duration) -> Option<WorkflowActivation> {
        self.poll_workflow_task(
            &queue_of(queue, TaskKind::Workflow),
            queue == STICKY,
            worker(),
            wait,
            std::future::pending(),
        )
        .await
        .unwrap()
    }

    async fn poll(&self) -> Option<WorkflowActivation> {
        self.poll_at(QUEUE, Duration::from_secs(2)).await
    }

    /// The workflow task that a worker gets from the normal queue.
    async fn task(&self) -> StartedWorkflowTask {
        task_of(self.poll().await)
    }

    /// The workflow task that a worker gets once the one that nobody works at has timed out.
    async fn task_after_its_timeout(&self) -> StartedWorkflowTask {
        assert!(self.poll().await.is_none(), "somebody has the task");
        task_of(self.poll_at(QUEUE, Duration::from_secs(10)).await)
    }

    /// The sticky worker polls once and finds nothing, so its queue has a worker for a while.
    async fn sticky_worker_polls(&self) {
        let found = self.poll_at(STICKY, Duration::from_millis(50)).await;
        assert!(found.is_none(), "{found:?}");
    }

    async fn activity_task(&self) -> Option<StartedActivityTask> {
        self.poll_activity_task(
            &queue_of(QUEUE, TaskKind::Activity),
            worker(),
            Duration::from_secs(4),
            std::future::pending(),
        )
        .await
        .unwrap()
    }

    async fn state_of(&self, run: RunKey) -> WorkflowState {
        self.load_run(run).await.unwrap().unwrap().0
    }

    /// What [`WORKFLOW`] is now.
    async fn run(&self) -> WorkflowState {
        self.state_of(run_key(WORKFLOW, RUN)).await
    }

    async fn status(&self) -> ExecutionStatus {
        self.run().await.status
    }

    async fn is_sticky(&self) -> bool {
        super::polls::sticky_of(&self.run().await).is_some()
    }

    /// The kinds of events in the history of [`WORKFLOW`].
    async fn kinds(&self) -> Vec<String> {
        let run = run_key(WORKFLOW, RUN);
        kinds_of(&self.history(run, 0, usize::MAX).await.unwrap())
    }

    async fn completion(&self, commands: Vec<WorkflowCommand>) -> WorkflowTaskCompletedRequest {
        completion(&self.run().await, commands, self.now())
    }

    async fn answer(&self, req: WorkflowTaskCompletedRequest) -> Result<CompletedWorkflowTask> {
        let deployment = CompletionDeployment::default();
        self.complete_workflow_task(req, deployment, None, QueryAnswers::new())
            .await
    }

    /// The worker of [`WORKFLOW`] completes its task with `commands`.
    async fn try_complete(&self, commands: Vec<WorkflowCommand>) -> Result<CompletedWorkflowTask> {
        self.answer(self.completion(commands).await).await
    }

    async fn complete(&self, commands: Vec<WorkflowCommand>) -> CompletedWorkflowTask {
        self.try_complete(commands).await.unwrap()
    }

    /// The worker completes its task, and wants the next one on its own queue within `window`.
    async fn complete_sticky(&self, window: Duration) {
        let req = WorkflowTaskCompletedRequest {
            sticky: Some(sticky(window)),
            ..self.completion(Vec::new()).await
        };
        self.answer(req).await.unwrap();
    }

    /// Start `count` workflows in `log`, which wait for a worker in a queue of their own and end in
    /// `timeout`. Gives their runs.
    async fn begin_others(&self, log: u8, count: usize, timeout: time::Duration) -> Vec<RunKey> {
        let ids = ids_in(log, count);
        for id in &ids {
            let start = StartRequest {
                workflow_run_timeout: Some(timeout),
                task_queue: TaskQueueName(OTHERS.into()),
                ..workflows::start_request(id, RUN, self.now())
            };
            self.send(start).await.unwrap();
        }
        ids.iter().map(|id| run_key(id, RUN)).collect()
    }

    /// [`WORKFLOW`] runs, and nobody has a task of it.
    async fn begin_and_wait(&self) {
        self.begin().await;
        self.task().await;
        self.complete(Vec::new()).await;
    }

    async fn nudge(&self, request_id: &str) {
        let signal = signal_request(request_id, self.now());
        self.signal(run_key(WORKFLOW, RUN), signal).await.unwrap();
    }

    fn terminate_request(&self, request_id: &str) -> TerminateRequest {
        TerminateRequest {
            reason: "operator".into(),
            details: Some(payloads("why")),
            identity: "tester".into(),
            links: Vec::new(),
            first_execution_run_id: None,
            request: request(request_id, self.now()),
            now: self.now(),
        }
    }

    /// Ask [`WORKFLOW`] something, and let the query go as far as it can without a worker.
    async fn ask(&self) -> JoinHandle<Result<QueryResult>> {
        let asked = tokio::spawn(query(self.fast.clone()));
        turns().await;
        asked
    }

    fn waits_in_the_buffer(&self) -> bool {
        self.queries.has_buffered(run_key(WORKFLOW, RUN))
    }
}

fn queue_of(name: &str, task_kind: TaskKind) -> QueueKey {
    QueueKey {
        namespace_id: NAMESPACE_ID,
        task_queue: TaskQueueName(name.into()),
        task_kind,
        build_id: None,
        deployment: None,
    }
}

fn sticky(window: Duration) -> StickySpec {
    StickySpec {
        legacy_deployment: false,
        queue: TaskQueueName(STICKY.into()),
        schedule_to_start_timeout: window.try_into().unwrap(),
    }
}

fn task_of(activation: Option<WorkflowActivation>) -> StartedWorkflowTask {
    match activation {
        Some(WorkflowActivation::WorkflowTask(task)) => task,
        other => panic!("expected a workflow task and got {other:?}"),
    }
}

/// `req`, with the next workflow task asked for in its answer.
fn wants_the_next(req: WorkflowTaskCompletedRequest) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        inline_workflow_task: Some(CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        }),
        ..req
    }
}

fn is_rejected(error: &anyhow::Error, by: impl FnOnce(&Reject) -> bool) -> bool {
    matches!(error.downcast_ref(), Some(KernelRejected(reject)) if by(reject))
}

fn is_closed(error: &anyhow::Error, status: ExecutionStatus) -> bool {
    is_rejected(
        error,
        |by| matches!(by, Reject::RunClosed(it) if *it == status),
    )
}

fn lacks(error: &anyhow::Error, feature: &str) -> bool {
    matches!(error.downcast_ref(), Some(NotOnFastPath { feature: it }) if *it == feature)
}
