//! One server that owns 32 shards: work between two workflows goes out with the commit
//! that asks for it, and no step waits for the driver's round.
//!
//! The clock is paused. It moves only when every task waits, so a wait that these tests
//! see is one that the server makes.

use std::{
    collections::BTreeSet,
    future::poll_fn,
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::Poll,
    time::Duration,
};

use tokeira_clock::Clock;
use tokeira_kernel::{
    Command, CompletionWorkflowTaskStart, HistoryEventKind, ParentClosePolicy, ResetRequest,
    SignalRequest, StartRequest, StartWorkflowTaskRequest, TerminateRequest, WorkflowCommand,
    WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest,
};
use tokeira_observability::BackgroundLoopLabel;
use tokeira_storage::{
    CallFault, CommitResult, InMemoryStore, IntentKey, IntentKind, LeaseCall, OUTBOUND_PAGE_LIMIT,
    OutgoingStream, PlannedFault, RunRepository, ScanBound, StoreWakes, tokio_store_clock,
};
use tokeira_types::{
    ExecutionRef, Memo, NamespaceId, Payload, Payloads, RequestContext, RequestId, RunId, RunKey,
    SearchAttributes, ShardEpoch, ShardId, WorkerIdentity, WorkflowId, WorkflowTaskToken,
    execution_home_bundle,
};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep},
};

use super::{
    bug_condition_exploration_tests::{CallerNamespace, NexusClient, callbacks, endpoint},
    driver::Work,
    test_repository::TestRepository,
};
use crate::{
    LaneConfig, TokeiraRuntime,
    construction::RuntimeConstruction,
    loop_counts::at_rest,
    nexus::NexusEndpointSpecTarget,
    runtime::{RuntimeConfig, tests::sample_start_request},
    successor::SuccessorPlan,
};

const SHARDS: u32 = 32;

/// A Nexus endpoint that answers each call at once with the operation's result.
const ENDPOINT: &str = "elsewhere";

/// How often a test looks. What is there after the first look took no time.
const LOOK: Duration = Duration::from_millis(1);

fn paused() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

struct Server {
    runtime: TokeiraRuntime<TestRepository<InMemoryStore>>,
    repo: Arc<TestRepository<InMemoryStore>>,
    store: InMemoryStore,
    clock: Arc<dyn Clock>,
}

impl Server {
    async fn start() -> Self {
        Self::start_with(RuntimeConstruction::default()).await
    }

    async fn start_with(construction: RuntimeConstruction) -> Self {
        Self::build(construction, true).await
    }

    /// Its loops rest if `rests`. Otherwise they keep the pace that they have with work.
    async fn build(construction: RuntimeConstruction, rests: bool) -> Self {
        let clock = tokio_store_clock();
        let store = InMemoryStore::with_shard_count(SHARDS).with_clock(clock.clone());
        if !rests {
            store.wakes().never_rest();
        }
        #[cfg(feature = "test-support")]
        store
            .wakes()
            .set_hint_gate(construction.hint_gate().cloned());
        let url = "https://nexus.example.test".into();
        let target = NexusEndpointSpecTarget::External { url };
        let repo = Arc::new(TestRepository::held(store.clone()));
        repo.hold_discovery.store(false, Ordering::SeqCst);
        let config = RuntimeConfig::default();
        let runtime = TokeiraRuntime::new_with_construction(
            repo.clone(),
            2,
            LaneConfig {
                controller_managed_placement: false,
                ..config.lane
            },
            config.timer_scanner,
            config.workflow_timeout_scanner,
            config.activity_timeout_scanner,
            config.nexus_timeout_scanner,
            endpoint(ENDPOINT, target).await,
            Arc::new(NexusClient::default()),
            callbacks(),
            SHARDS,
            "alone".into(),
            "node:1".into(),
            false,
            Some(Arc::new(CallerNamespace)),
            clock.clone(),
            construction,
        );
        for shard in (0..SHARDS).map(ShardId) {
            let shards = runtime.shard_ownership();
            let mut shards = shards.write().unwrap();
            shards.record_acquired(shard, ShardEpoch::ZERO);
            shards.mark_active(shard);
        }
        // Between two ticks, and with the round somewhere in the middle.
        sleep(Duration::from_millis(1_250)).await;
        Self {
            runtime,
            repo,
            store,
            clock,
        }
    }

    /// A start whose workflow has its home on `shard`.
    fn request(&self, name: &str, shard: u32) -> StartRequest {
        let namespace = NamespaceId(uuid::Uuid::from_u128(1));
        let mut start = sample_start_request(None, None);
        start.namespace_id = namespace;
        start.workflow_id = (0..)
            .map(|nth| WorkflowId(format!("{name}-{nth}")))
            .find(|id| {
                execution_home_bundle(namespace.0.as_bytes(), id.0.as_bytes(), SHARDS)
                    == ShardId(shard)
            })
            .unwrap();
        start.run_id = RunId(uuid::Uuid::from_u128(100 + u128::from(shard)));
        start.original_execution_run_id = Some(start.run_id);
        start.run_key = RunKey::derive(namespace, &start.workflow_id, start.run_id);
        start.request.request_id = RequestId(format!("start-{name}"));
        start.now = self.clock.now();
        start.request.received_at = start.now;
        start.workflow_task_timeout = time::Duration::minutes(10);
        start
    }

    async fn submit(&self, run: RunKey, command: Command) {
        let done = self.runtime.submit(run, command).await.unwrap();
        assert!(matches!(done, CommitResult::Applied { .. }), "{done:?}");
    }

    async fn state(&self, workflow: &StartRequest) -> Option<WorkflowState> {
        let run = self
            .store
            .lookup_run(workflow.namespace_id, &workflow.workflow_id, None)
            .await
            .unwrap()?;
        Some(self.of(run.current()).await)
    }

    async fn of(&self, run: RunKey) -> WorkflowState {
        match self.store.load_run(run).await.unwrap() {
            tokeira_kernel::LoadedRun::Existing(state) => state,
            tokeira_kernel::LoadedRun::Absent => panic!("the run exists"),
        }
    }

    async fn has(&self, run: RunKey, is: impl Fn(&HistoryEventKind) -> bool) -> bool {
        let history = self.store.read_history(run, 0, 1_000).await.unwrap();
        history.iter().any(|event| is(&event.kind))
    }

    /// The start of the workflow task that the run offers.
    async fn task_start(&self, run: RunKey) -> Command {
        let state = self.of(run).await;
        let task = state.pending_workflow_task.as_ref().expect("a task");
        Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: task.logical_seq,
            worker_identity: WorkerIdentity("worker".into()),
            request_id: format!("task-{}", task.logical_seq.0),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: state.task_queue.clone(),
            now: self.clock.now(),
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        })
    }

    async fn starts_task(&self, run: RunKey) {
        let start = self.task_start(run).await;
        self.submit(run, start).await;
    }

    /// The answer to the workflow task that the run has started. `next` starts the one after
    /// it in the same commit.
    async fn task_answer(
        &self,
        run: RunKey,
        commands: Vec<WorkflowCommand>,
        next: bool,
    ) -> WorkflowTaskCompletedRequest {
        let state = self.of(run).await;
        let task = state.pending_workflow_task.as_ref().expect("a task");
        WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: run,
                logical_seq: task.logical_seq,
                started_event_id: task.started_event_id.expect("a started task"),
                attempt: task.attempt,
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
            inline_workflow_task: next.then_some(CompletionWorkflowTaskStart {
                scope: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            }),
            heartbeat: Default::default(),
            force_new_workflow_task: next,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(self.clock.now()),
            now: self.clock.now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }
    }

    /// What comes of the answer to a workflow task.
    async fn completes_task(
        &self,
        run: RunKey,
        answer: WorkflowTaskCompletedRequest,
    ) -> anyhow::Result<CommitResult> {
        let continues = answer
            .commands
            .iter()
            .any(|command| matches!(command, WorkflowCommand::ContinueAsNew { .. }));
        let plan = continues.then(|| SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        });
        let answer = Command::WorkflowTaskCompleted(answer);
        let lane = self.runtime.pick_lane(run);
        lane.submit_with_successor(run, answer, plan).await
    }

    async fn answers_task(&self, run: RunKey, commands: Vec<WorkflowCommand>, next: bool) {
        let answer = self.task_answer(run, commands, next).await;
        let done = self.completes_task(run, answer).await.unwrap();
        assert!(matches!(done, CommitResult::Applied { .. }), "{done:?}");
    }

    /// The worker's whole turn.
    async fn does(&self, run: RunKey, commands: Vec<WorkflowCommand>) {
        self.starts_task(run).await;
        self.answers_task(run, commands, false).await;
    }

    async fn opens(&self, name: &str, shard: u32) -> StartRequest {
        let start = self.request(name, shard);
        self.submit(start.run_key, Command::Start(start.clone()))
            .await;
        start
    }

    fn terminate(&self) -> Command {
        Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "ended by the test".into(),
            details: None,
            identity: "test".into(),
            links: Vec::new(),
            request: RequestContext::unattributed(self.clock.now()),
            now: self.clock.now(),
        })
    }
}

/// Look until `$done` holds, and say how long it took.
macro_rules! took {
    ($what:literal, $done:expr) => {{
        let began = Instant::now();
        loop {
            sleep(LOOK).await;
            if $done {
                break;
            }
            assert!(
                began.elapsed() < Duration::from_secs(180),
                "{} never happens",
                $what
            );
        }
        began.elapsed()
    }};
}

// Below the macro, because it uses it.
#[cfg(feature = "test-support")]
#[path = "gate_tests.rs"]
mod gate;
#[path = "lost_answer_tests.rs"]
mod lost_answer;

impl Server {
    /// Let `parent` ask for `child` while its next workflow task runs already, and wait
    /// until the child is there and an attempt to release it has come to nothing.
    async fn waits_for_its_parent(&self, parent: &StartRequest, child: &StartRequest) {
        self.starts_task(parent.run_key).await;
        let command = child_of(child, ParentClosePolicy::Abandon);
        self.answers_task(parent.run_key, vec![command], true).await;
        took!("the parent knows the child, without an event", {
            let state = self.of(parent.run_key).await;
            let mut releases = state
                .outbound
                .iter()
                .flat_map(|it| it.child_releases.values());
            releases.any(|release| release.parent_started_event_id.is_none())
        });
        // Only an attempt at the release loads the parent now.
        let nothing = (parent.run_key, Vec::new());
        *self.repo.after_load.lock().unwrap() = Some(nothing);
        took!(
            "the round tries the release",
            self.repo.after_load.lock().unwrap().is_none()
        );
        let state = self.state(child).await.expect("the child exists");
        let gate = state.outbound.and_then(|outbound| outbound.child_gate);
        assert!(!gate.expect("a child waits at its gate").released);
    }

    /// Reset the run of `workflow` to the end of a workflow task, the first one being 0.
    async fn resets(&self, workflow: &StartRequest, task: usize) -> RunKey {
        self.tries_reset(workflow, task).await.unwrap()
    }

    async fn tries_reset(&self, workflow: &StartRequest, task: usize) -> anyhow::Result<RunKey> {
        let history = self.store.read_history(workflow.run_key, 0, 100).await;
        let history = history.unwrap();
        let ends = history
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
            .map(|event| event.event_id)
            .collect::<Vec<_>>();
        let mut request = RequestContext::unattributed(self.clock.now());
        request.request_id = RequestId("reset".into());
        let reset = self
            .runtime
            .reset_workflow(
                ExecutionRef {
                    namespace_id: workflow.namespace_id,
                    workflow_id: workflow.workflow_id.clone(),
                    run_id: Some(workflow.run_id),
                },
                ResetRequest {
                    fork_event_id: ends[task],
                    new_run_id: RunId(uuid::Uuid::from_u128(8)),
                    reapply_exclude_signal: false,
                    reapply_exclude_update: false,
                    reapply_exclude_nexus: false,
                    reapply_exclude_all: true,
                    post_reset_options: Vec::new(),
                    expected_current_run_key: None,
                    reason: "again".into(),
                    request,
                    now: self.clock.now(),
                },
            )
            .await?;
        Ok(reset.successor_run_key)
    }

    /// What closed runs with their home on `shard` owe.
    async fn intents(&self, shard: ShardId) -> BTreeSet<IntentKey> {
        let mut found = BTreeSet::new();
        loop {
            let after = found.last().copied();
            let page = self
                .store
                .read_intent_page(shard, ScanBound::Capture, after, OUTBOUND_PAGE_LIMIT)
                .await
                .unwrap();
            if page.rows.is_empty() {
                return found;
            }
            found.extend(page.rows.into_iter().map(|row| row.key));
        }
    }
}

/// Takes the wakes that commits send to the driver. A notification goes to whoever has
/// waited longest, so these places have to stand in front of the driver's own.
struct TakenWakes<'a>(Vec<Pin<Box<dyn Future<Output = Streams> + 'a>>>);

type Streams = BTreeSet<(ShardId, OutgoingStream)>;

impl<'a> TakenWakes<'a> {
    async fn new(wakes: &'a StoreWakes) -> Self {
        let mut taken = Self(Vec::new());
        for _ in 0..100 {
            taken.0.push(Box::pin(wakes.outgoing()));
        }
        for place in 0..taken.0.len() {
            assert!(!taken.has_one(place).await);
        }
        // With its next tick the driver begins to wait anew, behind them.
        sleep(Duration::from_millis(200)).await;
        taken
    }

    async fn has_one(&mut self, place: usize) -> bool {
        let place = &mut self.0[place];
        poll_fn(|context| Poll::Ready(place.as_mut().poll(context).is_ready())).await
    }

    /// There were wakes, and places are left, so none has reached the driver.
    async fn has_every_wake(&mut self) {
        assert!(self.has_one(0).await);
        assert!(!self.has_one(self.0.len() - 1).await);
    }
}

/// End the run and begin the next one of its chain.
fn continues(run: &StartRequest, input: Payloads) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        new_run_id: RunId(uuid::Uuid::from_u128(7)),
        workflow_type: run.workflow_type.clone(),
        task_queue: run.task_queue.clone(),
        input,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: run.workflow_task_timeout,
        retry_policy: None,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

fn child_of(start: &StartRequest, policy: ParentClosePolicy) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        versioning_override: None,
        child_workflow_id: start.workflow_id.clone(),
        namespace_id: start.namespace_id,
        namespace: None,
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: policy,
        reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
        priority: None,
    }
}

fn completes() -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    }
}

/// Whether the run's first task is there for a worker. A child's waits until the parent
/// knows that it has started.
fn runs(state: Option<&WorkflowState>) -> bool {
    state.is_some_and(|state| {
        state.pending_workflow_task.is_some()
            && state
                .outbound
                .as_ref()
                .and_then(|outbound| outbound.child_gate.as_ref())
                .is_none_or(|gate| gate.released)
    })
}

#[test]
fn a_child_starts_and_its_result_returns_without_a_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let mut waits = Vec::new();
        // The homes of the two lie differently to the round each time.
        for (parent, child, terminated) in [(3, 20, false), (20, 3, false), (31, 30, true)] {
            let name = format!("child-of-{parent}");
            let parent = server.opens(&format!("parent-{parent}"), parent).await;
            let child = server.request(&name, child);
            let command = child_of(&child, ParentClosePolicy::Abandon);
            server.does(parent.run_key, vec![command]).await;
            waits.push(took!(
                "a child can run after its parent asks",
                runs(server.state(&child).await.as_ref())
            ));
            let run = server.state(&child).await.unwrap().run_key;
            if terminated {
                server.submit(run, server.terminate()).await;
            } else {
                server.does(run, vec![completes()]).await;
            }
            waits.push(took!(
                "the parent has the result after the child's end",
                server
                    .has(parent.run_key, |event| matches!(
                        event,
                        HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
                            | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
                            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. }
                    ))
                    .await
            ));
        }
        assert_eq!(waits, [LOOK; 6]);
    });
}

#[test]
fn signals_and_cancellations_between_workflows_need_no_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let sender = server.opens("sender", 9).await;
        let target = server.opens("target", 27).await;
        let signal = WorkflowCommand::SignalExternalWorkflowExecution {
            child_workflow_only: false,
            target_namespace_id: target.namespace_id,
            target_namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: None,
            signal_name: "order".into(),
            input: Payloads::default(),
            header: None,
            control: String::new(),
        };
        server.does(sender.run_key, vec![signal]).await;
        let signalled = took!(
            "a signal arrives and its sender knows",
            server
                .has(target.run_key, |event| matches!(
                    event,
                    HistoryEventKind::WorkflowExecutionSignaled { .. }
                ))
                .await
                && server
                    .of(sender.run_key)
                    .await
                    .pending_external_signals
                    .is_empty()
        );
        let cancel = WorkflowCommand::RequestCancelExternalWorkflowExecution {
            reason: String::new(),
            child_workflow_only: false,
            target_namespace_id: target.namespace_id,
            target_namespace: None,
            target_workflow_id: target.workflow_id.clone(),
            target_run_id: None,
            control: String::new(),
        };
        server.does(sender.run_key, vec![cancel]).await;
        let cancelled = took!(
            "a cancellation arrives and its sender knows",
            server
                .has(target.run_key, |event| matches!(
                    event,
                    HistoryEventKind::WorkflowExecutionCancelRequested { .. }
                ))
                .await
                && server
                    .of(sender.run_key)
                    .await
                    .pending_external_cancels
                    .is_empty()
        );
        assert_eq!([signalled, cancelled], [LOOK; 2]);
    });
}

#[test]
fn the_end_of_a_parent_reaches_its_children_without_a_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let parent = server.opens("parent", 9).await;
        let (ends, asked) = (server.request("ends", 27), server.request("asked", 2));
        let commands = vec![
            child_of(&ends, ParentClosePolicy::Terminate),
            child_of(&asked, ParentClosePolicy::RequestCancel),
        ];
        server.does(parent.run_key, commands).await;
        let started = took!(
            "both children can run",
            runs(server.state(&ends).await.as_ref()) && runs(server.state(&asked).await.as_ref())
        );
        server.submit(parent.run_key, server.terminate()).await;
        let closed = took!(
            "one child ends and the other is asked to",
            !server.state(&ends).await.unwrap().is_open()
                && server.state(&asked).await.unwrap().cancel_requested
        );
        assert_eq!([started, closed], [LOOK; 2]);
    });
}

/// While the parent's next workflow task runs, its history can't take the child's start.
/// The child waits for that task's end, as before, and then for nothing more.
#[test]
fn a_child_whose_start_was_buffered_runs_as_soon_as_the_parents_task_ends() {
    paused().block_on(async {
        let server = Server::start().await;
        let parent = server.opens("parent", 9).await;
        let child = server.request("child", 27);
        server.waits_for_its_parent(&parent, &child).await;
        server.answers_task(parent.run_key, Vec::new(), false).await;
        let waited = took!(
            "the child can run",
            runs(server.state(&child).await.as_ref())
        );
        assert_eq!(waited, LOOK);
    });
}

/// The reset point lies after the parent asked for the child and before it heard of the
/// child's start. So the new run asks again, and finds the child that runs already.
#[test]
fn a_reset_parent_finds_its_child_without_a_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let parent = server.opens("parent", 9).await;
        let child = server.request("child", 27);
        server.starts_task(parent.run_key).await;
        let command = child_of(&child, ParentClosePolicy::Abandon);
        server
            .answers_task(parent.run_key, vec![command], true)
            .await;
        server.answers_task(parent.run_key, Vec::new(), false).await;
        took!(
            "the child can run",
            runs(server.state(&child).await.as_ref())
        );
        let child = server.state(&child).await.unwrap().run_id;
        let successor = server.resets(&parent, 1).await;
        let waited = took!(
            "the new run knows its child",
            server
                .of(successor)
                .await
                .children
                .values()
                .any(|known| known.child_run_id == Some(child))
        );
        assert_eq!(waited, LOOK);
    });
}

/// The new run takes the place of the current one, which ends like any other run: its child
/// has to end too.
#[test]
fn a_reset_of_an_older_run_ends_the_children_of_the_current_one_without_a_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let older = server.opens("parent", 9).await;
        let next = continues(&older, Payloads::default());
        server.does(older.run_key, vec![next]).await;
        // A run that follows so soon after the last one has to wait for its first task.
        took!(
            "the next run can begin",
            runs(server.state(&older).await.as_ref())
        );
        let current = server.state(&older).await.unwrap().run_key;
        assert_ne!(current, older.run_key);
        let child = server.request("child", 27);
        let command = child_of(&child, ParentClosePolicy::Terminate);
        server.does(current, vec![command]).await;
        took!(
            "the child can run",
            runs(server.state(&child).await.as_ref())
        );
        server.resets(&older, 0).await;
        assert!(!server.of(current).await.is_open());
        let waited = took!(
            "the child ends",
            !server.state(&child).await.unwrap().is_open()
        );
        assert_eq!(waited, LOOK);
    });
}

/// How long the round takes to read every stream once: 32 homes with six kinds of
/// operations, the intents and the publications, at sixteen reads in each tick of 100 ms.
/// The place where a home begins moves, which can cost one tick more.
const TURN: Duration = Duration::from_millis(1_700);

/// How long an empty stream goes unread at most.
const REST: Duration = Duration::from_secs(60);

impl Server {
    /// Wait until every part of the loop rests for a minute at a time, and has been looked at
    /// for the last time just now.
    async fn rests_for_long(&self, background_loop: BackgroundLoopLabel) {
        let parts = match background_loop {
            BackgroundLoopLabel::Timers => SHARDS,
            // Six kinds of operations, the intents and the publications.
            BackgroundLoopLabel::Outgoing => SHARDS * 8,
            other => panic!("the repository doesn't tell of {other:?}"),
        };
        let (looks, mut looked) = mpsc::unbounded_channel();
        *self.repo.looks.lock().unwrap() = Some(looks);
        for _ in 0..parts as usize * at_rest(REST * 2).len() {
            while looked.recv().await.unwrap().0 != background_loop {}
        }
        *self.repo.looks.lock().unwrap() = None;
    }

    /// How long it takes until the child of a parent can run, and until the parent has the
    /// child's result. The start and the release are two steps, the result is one.
    async fn child_and_result(&self) -> (Duration, Duration) {
        let parent = self.opens("parent", 3).await;
        let child = self.request("child", 20);
        let command = child_of(&child, ParentClosePolicy::Abandon);
        self.does(parent.run_key, vec![command]).await;
        let started = took!(
            "a child can run after its parent asks",
            runs(self.state(&child).await.as_ref())
        );
        let run = self.state(&child).await.unwrap().run_key;
        self.does(run, vec![completes()]).await;
        let returned = took!(
            "the parent has the result after the child's end",
            self.has(parent.run_key, |event| matches!(
                event,
                HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
            ))
            .await
        );
        (started, returned)
    }
}

/// The streams have been empty for long, so nobody reads them. The commit says which one to
/// read, also if the row itself isn't handed over.
#[test]
fn a_child_and_its_result_come_from_rest_when_they_are_not_announced() {
    paused().block_on(async {
        let server = Server::start().await;
        server.runtime.lose_announced_work();
        server.rests_for_long(BackgroundLoopLabel::Outgoing).await;
        let (started, returned) = server.child_and_result().await;
        // The start is read at once. The stream that had it isn't found empty before its next
        // turn, but it has all the places it needs. So the release in the same home is read
        // with the next round, and so is the result.
        let round = Duration::from_millis(100);
        assert!(started <= round + LOOK, "{started:?}");
        assert!(returned <= round + LOOK, "{returned:?}");

        // A server whose streams never rest reads all three at their turns.
        let server = Server::build(RuntimeConstruction::default(), false).await;
        server.runtime.lose_announced_work();
        let never = server.child_and_result().await;
        assert!(started < never.0 && returned < never.1, "{never:?}");
        assert!(TURN / 2 < never.0 && never.0 <= TURN * 2, "{never:?}");
        assert!(never.1 <= TURN, "{never:?}");
    });
}

/// The parent's home has places for eight starts at a time, so its stream takes many turns. On
/// the ticks alone those would take longer than this.
#[test]
fn many_children_that_are_not_announced_dont_wait_for_the_ticks() {
    const CHILDREN: u32 = 100;
    paused().block_on(async {
        let server = Server::start().await;
        server.runtime.lose_announced_work();
        server.rests_for_long(BackgroundLoopLabel::Outgoing).await;
        let parent = server.opens("parent", 3).await;
        let children =
            (0..CHILDREN).map(|nth| server.request(&format!("child-{nth}"), nth % SHARDS));
        let children: Vec<_> = children.collect();
        let commands = children
            .iter()
            .map(|it| child_of(it, ParentClosePolicy::Abandon));
        server.does(parent.run_key, commands.collect()).await;
        let mut left = children.iter();
        let mut next = left.next();
        let took = took!("the last child can run", {
            while let Some(child) = next
                && runs(server.state(child).await.as_ref())
            {
                next = left.next();
            }
            next.is_none()
        });
        assert!(took < TURN * (CHILDREN / 8), "{took:?}");
    });
}

/// What commits name, and what wakes the round, are hints. Without a single one the ticks
/// do the same work, later.
#[test]
fn a_child_and_its_result_also_come_when_every_hint_is_lost() {
    paused().block_on(async {
        let server = Server::start().await;
        server.runtime.lose_announced_work();
        let wakes = server.store.wakes();
        let mut taken = TakenWakes::new(&wakes).await;
        server.rests_for_long(BackgroundLoopLabel::Outgoing).await;
        let (started, returned) = server.child_and_result().await;
        // Many streams can be due at once, and then the order comes to each within a turn.
        assert!(
            TURN < started && started <= (REST + TURN) * 2,
            "{started:?}"
        );
        assert!(LOOK < returned && returned <= REST + TURN, "{returned:?}");

        // A visit that found a row leaves the sweep on that row. The next visit only finds
        // the sweep's end, so the same row needs a second turn.
        let parent = server.opens("busy-parent", 3).await;
        let child = server.request("late-child", 20);
        server.waits_for_its_parent(&parent, &child).await;
        server.answers_task(parent.run_key, Vec::new(), false).await;
        let released = took!(
            "the child can run",
            runs(server.state(&child).await.as_ref())
        );
        assert!(TURN < released && released <= TURN * 2, "{released:?}");
        taken.has_every_wake().await;
    });
}

/// The timer is there long before the server hears of it. What came after its time comes after
/// it in the history, too. The second one is due before the store tells of a commit that isn't
/// answered.
#[test]
fn a_timer_fires_in_time_while_its_commit_isnt_answered() {
    for (due, signaled) in [(1_000, 1_200), (50, 70)] {
        a_signal_comes_after_the_timer(due, signaled);
    }
}

/// How many milliseconds after its commit was sent the timer is due, and the signal comes.
fn a_signal_comes_after_the_timer(due: i64, signaled: u64) {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("timed", 9).await;
        server.starts_task(run.run_key).await;
        server.rests_for_long(BackgroundLoopLabel::Timers).await;

        let held = CallFault::HeldBack {
            applied: Duration::from_millis(20),
            answered: Duration::from_millis(1_500),
            lost: false,
        };
        let held = PlannedFault::next(LeaseCall::Commit, held);
        let planned = held.clone().for_workflow(run.workflow_id.clone());
        server.store.plan_lease_fault(planned);
        let late = i64::try_from(signaled).unwrap() - due;
        let due = server.clock.now() + time::Duration::milliseconds(due);
        let timer = WorkflowCommand::StartTimer {
            timer_id: "due".into(),
            fire_at: due,
        };
        let signal = async {
            sleep(Duration::from_millis(signaled)).await;
            let now = server.clock.now();
            let signal = SignalRequest {
                signal_name: "later".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext::unattributed(now),
                now,
            };
            server.submit(run.run_key, Command::Signal(signal)).await;
        };
        tokio::join!(server.answers_task(run.run_key, vec![timer], false), signal);
        assert!(held.has_hit());

        let history = server.store.read_history(run.run_key, 0, 100).await;
        let events = history.unwrap().into_iter();
        let events: Vec<_> = events
            .filter_map(|event| match event.kind {
                HistoryEventKind::TimerFired { .. } => Some(("timer", event.happened_at - due)),
                HistoryEventKind::WorkflowExecutionSignaled { .. } => {
                    Some(("signal", event.happened_at - due))
                }
                _ => None,
            })
            .collect();
        let expected = [("timer", 0), ("signal", late)];
        assert_eq!(
            events,
            expected.map(|(name, late)| (name, time::Duration::milliseconds(late)))
        );
    });
}

/// The next run of a chain whose start didn't fit into the commit that ends the last one.
#[test]
fn a_successor_that_the_store_keeps_with_the_close_starts_without_a_tick() {
    paused().block_on(async {
        let server = Server::start().await;
        let first = server.opens("chain", 9).await;
        server.repo.refuse_pair.store(true, Ordering::SeqCst);
        let next = continues(&first, Payloads::default());
        server.does(first.run_key, vec![next]).await;
        let waited = took!(
            "the next run exists",
            server
                .state(&first)
                .await
                .is_some_and(|state| state.run_key != first.run_key && state.is_open())
        );
        assert_eq!(waited, LOOK);
    });
}

/// If the rows of a close don't fit into its commit, one row is written for all children.
/// Their own rows come later, so nothing may look for them yet.
#[test]
fn a_close_names_only_rows_that_its_commit_has_written() {
    // How many children end with their parent, how large a next run's input is, if there is
    // a next run whose start the store has to keep, and whether that is too much.
    let cases = [
        (3, None, false),
        (1_000, None, false),
        (1_001, None, true),
        (999, Some(0), false),
        (1_000, Some(0), true),
        // Such an input takes two rows, and three.
        (998, Some(1_500_000), false),
        (998, Some(2_500_000), true),
        // Such an input takes five, and nearly all the bytes of a commit.
        (3, Some(4_170_000), false),
        (900, Some(4_170_000), true),
    ];
    for (children, input, batched) in cases {
        paused().block_on(async {
            let server = Server::start().await;
            // What the commits write stays as it is, and what they name can be looked at.
            server.repo.hold_discovery.store(true, Ordering::SeqCst);
            server.runtime.lose_announced_work();
            let parent = server.opens("parent", 9).await;
            let mut child = server.request("child", 27);
            let asks = (0..children).map(|nth| {
                child.workflow_id = WorkflowId(format!("child-{nth}"));
                child_of(&child, ParentClosePolicy::Terminate)
            });
            let asks = asks.collect();
            server.starts_task(parent.run_key).await;
            server.answers_task(parent.run_key, asks, true).await;
            server.runtime.take_lost_work();
            let end = match input {
                None => completes(),
                Some(bytes) => {
                    server.repo.refuse_pair.store(true, Ordering::SeqCst);
                    let input = Payload::new(vec![7; bytes]);
                    continues(&parent, Payloads(vec![input]))
                }
            };
            server.answers_task(parent.run_key, vec![end], false).await;

            let named = server.runtime.take_lost_work().into_iter();
            let named: BTreeSet<_> = named
                .map(|work| match work {
                    Work::Intent(row) => row.key,
                    other => panic!("{other:?} of a closed run"),
                })
                .collect();
            let mut written = server.intents(ShardId(9)).await;
            let batches = written.extract_if(.., |key| key.kind == IntentKind::CloseBatch);
            assert_eq!(
                batches.count(),
                usize::from(batched),
                "{children} {input:?}"
            );
            let expected = if batched { 0 } else { children } + usize::from(input.is_some());
            assert_eq!(written.len(), expected, "{children} {input:?}");
            assert!(
                named == written,
                "{children} {input:?}: {} named",
                named.len()
            );
        });
    }
}
