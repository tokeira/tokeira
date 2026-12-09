//! The workflow component driven through the real CHASM engine over the durable
//! store: a one-activity workflow with a retry, a timer, a workflow-task timeout,
//! an effect on another run committed with its pending entry, and the run rebuilt
//! from the log alone.
// Helpers outside `#[test]` functions are not covered by clippy.toml's test
// allowance; this file is test-only.
#![allow(clippy::unwrap_used)]

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI64, Ordering},
};

use async_trait::async_trait;
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component, ComponentRef, ExecutionKey, LifecycleState, Registry,
    ScheduledTask, Task, archetype_id_for_fqn,
};
use tokeira_fastpath::{
    DurableNodeStore, FaultPlan, MemoryLog, StoreConfig,
    workflow::{
        ActivityDispatch, FailOutcome, FastPathLibrary, WorkflowError, WorkflowRun,
        WorkflowTaskDispatch, activity_dispatch_type, staleness_disagreements,
        workflow_task_dispatch_type,
    },
};
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartMode, ActivityStartRequest,
    ActivityState, Command, CompletionWorkflowTaskStart, ContinueAsNewAdvicePolicy,
    HistoryEventKind, RetryState, SignalRequest, StartRequest, StartWorkflowTaskRequest,
    UpdateRequest, WorkflowCommand, WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits,
    WorkflowTaskType,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome,
    chasm::{
        ChasmEngine, ChasmTimerSweeper, CollectingVisibilitySink, DispatchMultiplexer,
        SideEffectExecutor, TypedEngine,
    },
    retry::ActivityFailure,
};
use tokeira_types::{
    ExecutionStatus, Memo, NamespaceId, Payload, Payloads, RequestContext, RequestId, RetryPolicy,
    RunId, RunKey, SearchAttributes, ShardEpoch, TaskQueueName, WorkerIdentity, WorkflowId,
    WorkflowTaskToken, WorkflowType,
};

const SECOND: i64 = 1_000_000_000;
const T0: i64 = 1_700_000_000 * SECOND;
const QUEUE: &str = "fastpath-queue";

/// Records every side-effect task the engine dispatches, in order.
#[derive(Default)]
struct Dispatched {
    workflow_tasks: Mutex<Vec<WorkflowTaskDispatch>>,
    activities: Mutex<Vec<ActivityDispatch>>,
}

struct Recorder {
    task_type_id: u32,
    seen: Arc<Dispatched>,
}

#[async_trait]
impl SideEffectExecutor for Recorder {
    fn task_type_id(&self) -> u32 {
        self.task_type_id
    }

    async fn execute(&self, _: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<()> {
        if self.task_type_id == workflow_task_dispatch_type() {
            let task = WorkflowTaskDispatch::decode(&task.payload)?;
            self.seen.workflow_tasks.lock().unwrap().push(task);
        } else {
            let task = ActivityDispatch::decode(&task.payload)?;
            self.seen.activities.lock().unwrap().push(task);
        }
        Ok(())
    }
}

struct Stack {
    engine: Arc<ChasmEngine>,
    sweeper: ChasmTimerSweeper,
    clock: Arc<AtomicI64>,
    seen: Arc<Dispatched>,
}

impl Stack {
    async fn open(log: &Arc<MemoryLog>, now: i64) -> Self {
        // One log: these tests count its segments.
        let (store, _) = DurableNodeStore::open(
            vec![log.clone() as Arc<dyn tokeira_fastpath::Log>],
            Arc::new(FaultPlan::none()),
            StoreConfig::default(),
        )
        .await
        .unwrap();
        let mut registry = Registry::builder();
        registry.register_library::<FastPathLibrary>().unwrap();
        let mux = Arc::new(DispatchMultiplexer::default());
        let seen = Arc::new(Dispatched::default());
        for task_type_id in [workflow_task_dispatch_type(), activity_dispatch_type()] {
            mux.register(Arc::new(Recorder {
                task_type_id,
                seen: seen.clone(),
            }))
            .unwrap();
        }
        let clock = Arc::new(AtomicI64::new(now));
        let source = clock.clone();
        let engine = Arc::new(
            ChasmEngine::new(
                Arc::new(store),
                Arc::new(registry.build()),
                mux,
                Arc::new(CollectingVisibilitySink::default()),
            )
            .with_clock(Arc::new(move || source.load(Ordering::SeqCst))),
        );
        let sweeper = ChasmTimerSweeper::new(engine.clone());
        Self {
            engine,
            sweeper,
            clock,
            seen,
        }
    }

    fn typed(&self) -> TypedEngine<WorkflowRun> {
        TypedEngine::new(self.engine.clone())
    }

    fn now(&self) -> OffsetDateTime {
        at(self.clock.load(Ordering::SeqCst))
    }

    fn advance(&self, by: Duration) {
        self.clock.fetch_add(
            i64::try_from(by.whole_nanoseconds()).unwrap(),
            Ordering::SeqCst,
        );
    }

    async fn update(
        &self,
        f: impl FnMut(
            &mut WorkflowRun,
            &mut dyn tokeira_chasm::MutableContext,
        ) -> Result<(), ChasmError>,
    ) -> Result<(), ChasmError> {
        self.typed().update(&reference(), f).await.map(|_| ())
    }

    async fn read<R>(&self, f: impl FnOnce(&WorkflowRun) -> R) -> R {
        self.typed()
            .read(&reference(), |c, _| Ok(f(c)))
            .await
            .unwrap()
    }

    async fn apply(&self, command: Command) {
        self.update(move |c, ctx| Ok(c.apply(command.clone(), ctx).map(|_| ())?))
            .await
            .unwrap();
    }

    fn workflow_tasks(&self) -> usize {
        self.seen.workflow_tasks.lock().unwrap().len()
    }

    fn activities(&self) -> Vec<ActivityDispatch> {
        self.seen.activities.lock().unwrap().clone()
    }
}

fn at(nanos: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos)).unwrap()
}

fn ids() -> (NamespaceId, WorkflowId, RunId, RunKey) {
    let namespace_id = NamespaceId(tokeira_types::Uuid::from_u128(1));
    let workflow_id = WorkflowId("fastpath-workflow".into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(2));
    let run_key = RunKey::derive(namespace_id, &workflow_id, run_id);
    (namespace_id, workflow_id, run_id, run_key)
}

fn key() -> ExecutionKey {
    let (namespace_id, workflow_id, run_id, _) = ids();
    ExecutionKey::new(
        namespace_id.0.to_string(),
        workflow_id.0,
        run_id.0.to_string(),
    )
}

fn reference() -> ComponentRef {
    ComponentRef::new(
        key(),
        archetype_id_for_fqn(WorkflowRun::FQN),
        Default::default(),
        vec![],
        Default::default(),
    )
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![Payload::new(data.as_bytes().to_vec())])
}

fn request(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: now,
    }
}

fn start_request(now: OffsetDateTime) -> StartRequest {
    let (namespace_id, workflow_id, run_id, run_key) = ids();
    StartRequest {
        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key,
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("one-activity".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        input: payloads("input"),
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
        first_execution_run_id: Some(run_id),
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
        first_run_started_at: None,
        request: request("start", now),
        now,
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

async fn start(stack: &Stack) {
    start_from(stack, start_request(stack.now())).await;
}

async fn start_from(stack: &Stack, request: StartRequest) {
    let (_, _, _, run_key) = ids();
    stack
        .typed()
        .start_with(
            key(),
            WorkflowRun::initial(&run_key).unwrap(),
            Some("start".into()),
            BusinessIdPolicy::default(),
            move |c, ctx| Ok(c.start(request.clone(), ctx).map(|_| ())?),
        )
        .await
        .unwrap();
}

/// Start the pending workflow task, as a worker's poll does.
async fn start_workflow_task(stack: &Stack) {
    let logical_seq = stack
        .read(|c| {
            c.state()
                .unwrap()
                .unwrap()
                .pending_workflow_task
                .unwrap()
                .logical_seq
        })
        .await;
    let now = stack.now();
    stack
        .apply(Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq,
            worker_identity: WorkerIdentity("worker".into()),
            request_id: format!("poll-{}", logical_seq.0),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: false,
            target_deployment_version: None,
            polled_task_queue: TaskQueueName(QUEUE.into()),
            now,
        }))
        .await;
}

/// Complete the started workflow task with `commands`.
fn complete_request(
    stack_now: OffsetDateTime,
    run: &WorkflowRun,
    commands: Vec<WorkflowCommand>,
) -> Command {
    let state = run.state().unwrap().unwrap();
    let pending = state.pending_workflow_task.unwrap();
    Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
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
        command_sizes: Vec::new(),
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: WorkflowTaskCompletionLimits::default(),
        delivered_update_ids: Default::default(),
        request: request("complete", stack_now),
        now: stack_now,
    })
}

async fn complete_workflow_task(stack: &Stack, commands: Vec<WorkflowCommand>) {
    let now = stack.now();
    let command = stack.read(|c| complete_request(now, c, commands)).await;
    stack.apply(command).await;
}

fn schedule_activity() -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: "a1".into(),
        activity_type: "greet".into(),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("activity-input"),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        }),
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(Duration::seconds(30)),
        heartbeat_timeout: None,
        priority: None,
    }
}

async fn start_activity(stack: &Stack) {
    let now = stack.now();
    stack
        .update(move |c, ctx| {
            Ok(c.start_activity(
                ActivityStartRequest {
                    request_id: None,
                    activity_id: "a1".into(),
                    identity: WorkerIdentity("worker".into()),
                    principal: None,
                    mode: ActivityStartMode::Poll,
                    now,
                },
                ctx,
            )
            .map(|_| ())?)
        })
        .await
        .unwrap();
}

/// Event kind names, in history order, with event ids checked dense from 1.
async fn kinds(stack: &Stack) -> Vec<String> {
    let history = stack.read(|c| c.history().unwrap()).await;
    for (index, (event, _)) in history.iter().enumerate() {
        assert_eq!(event.event_id, i64::try_from(index).unwrap() + 1);
    }
    history
        .iter()
        .map(|(event, _)| {
            let debug = format!("{:?}", event.kind);
            debug
                .split(|c: char| !c.is_alphanumeric())
                .next()
                .unwrap()
                .to_owned()
        })
        .collect()
}

// A one-activity workflow whose first attempt fails and is retried after its
// backoff, then completes: every effect leaves through the engine's dispatch,
// and the history is the one Temporal writes for the same lineage.
#[tokio::test]
async fn a_one_activity_workflow_with_a_retry_completes() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;

    start(&stack).await;
    assert_eq!(stack.workflow_tasks(), 1);
    start_workflow_task(&stack).await;
    complete_workflow_task(&stack, vec![schedule_activity()]).await;
    assert_eq!(
        stack
            .activities()
            .iter()
            .map(|a| a.attempt)
            .collect::<Vec<_>>(),
        vec![1]
    );

    start_activity(&stack).await;
    let now = stack.now();
    let (outcome, _) = stack
        .typed()
        .update(&reference(), |c, ctx| {
            Ok(c.fail_activity(
                "a1",
                Payload::new(b"boom".to_vec()),
                &ActivityFailure::Application {
                    error_type: "Boom".into(),
                    non_retryable: false,
                    next_retry_delay: None,
                },
                None,
                Some(WorkerIdentity("worker".into())),
                request("fail-1", now),
                ctx,
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        outcome,
        FailOutcome::Retrying {
            attempt: 2,
            dispatch_at: now + Duration::seconds(1),
        }
    );
    // The retry waits out its backoff as a pure task; nothing is dispatched yet.
    assert_eq!(stack.activities().len(), 1);
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(
        stack
            .activities()
            .iter()
            .map(|a| a.attempt)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );

    start_activity(&stack).await;
    let now = stack.now();
    stack
        .apply(Command::ActivityResolved(ActivityResolvedRequest {
            activity_id: "a1".into(),
            resolution: ActivityResolution::Completed {
                result: payloads("hello"),
            },
            worker_identity: Some(WorkerIdentity("worker".into())),
            request: request("complete-a1", now),
            now,
        }))
        .await;
    assert_eq!(stack.workflow_tasks(), 2);
    start_workflow_task(&stack).await;
    complete_workflow_task(
        &stack,
        vec![WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }],
    )
    .await;

    let (status, lifecycle) = stack
        .read(|c| (c.state().unwrap().unwrap().status, c.lifecycle()))
        .await;
    assert_eq!(status, ExecutionStatus::Completed);
    assert_eq!(lifecycle, LifecycleState::Completed);
    // A retry policy makes the activity's start transient: it is written when the
    // attempt resolves, not when it starts.
    assert_eq!(
        kinds(&stack).await,
        [
            "WorkflowExecutionStartedV2",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
            "WorkflowTaskCompleted",
            "ActivityTaskScheduled",
            "ActivityTaskStarted",
            "ActivityTaskCompleted",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
            "WorkflowTaskCompleted",
            "WorkflowExecutionCompleted",
        ]
    );
    assert_eq!(staleness_disagreements(), 0);

    // Driven one request at a time, each of the ten transitions is one insert:
    // start, task started, task completed, attempt 1 started, retry, retry due,
    // attempt 2 started, completed, task started, task completed.
    assert_eq!(log.snapshot().len(), 10);

    // Every transition went to the log; a process that has only the log rebuilds
    // the same run.
    let history = stack.read(|c| c.history().unwrap()).await;
    let state = stack.read(|c| c.state().unwrap()).await;
    let rebuilt = Stack::open(&log, stack.clock.load(Ordering::SeqCst)).await;
    assert_eq!(rebuilt.read(|c| c.history().unwrap()).await, history);
    assert_eq!(rebuilt.read(|c| c.state().unwrap()).await, state);
}

// A user timer fires through the sweeper as a pure task and schedules the next
// workflow task.
#[tokio::test]
async fn a_timer_fires_and_schedules_a_workflow_task() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    start(&stack).await;
    start_workflow_task(&stack).await;
    let fire_at = stack.now() + Duration::seconds(5);
    complete_workflow_task(
        &stack,
        vec![WorkflowCommand::StartTimer {
            timer_id: "t1".into(),
            fire_at,
        }],
    )
    .await;
    assert_eq!(stack.workflow_tasks(), 1);

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;
    assert_eq!(stack.workflow_tasks(), 1, "the timer fired early");

    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(stack.workflow_tasks(), 2);
    let kinds = kinds(&stack).await;
    assert_eq!(
        kinds[kinds.len() - 3..],
        ["TimerStarted", "TimerFired", "WorkflowTaskScheduled"]
    );
}

// A started workflow task that outlives its timeout times out and is scheduled
// again as attempt 2. A retried task is transient: its scheduled and started
// events are not written until it completes
// (service/history/workflow/mutable_state_impl.go:2250 @ v1.31.0).
#[tokio::test]
async fn a_workflow_task_times_out_and_is_scheduled_again() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    start(&stack).await;
    start_workflow_task(&stack).await;

    stack.advance(Duration::seconds(10));
    stack.sweeper.sweep_once().await;
    let kinds = kinds(&stack).await;
    assert_eq!(
        kinds[kinds.len() - 2..],
        ["WorkflowTaskStarted", "WorkflowTaskTimedOut"]
    );
    let attempt = stack
        .read(|c| {
            c.state()
                .unwrap()
                .unwrap()
                .pending_workflow_task
                .unwrap()
                .attempt
        })
        .await;
    assert_eq!(attempt, 2);
    assert_eq!(stack.workflow_tasks(), 2);
}

// A completion that asks for its successor inline starts it in the same
// transition and dispatches nothing, so no poller can take it too; the task
// still times out like a polled one (`respondworkflowtaskcompleted/api.go:533,
// 703-728` @ v1.31.0, whose task generator adds the start-to-close timer for
// every started task).
#[tokio::test]
async fn an_inline_task_is_not_dispatched_and_times_out() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    start(&stack).await;
    start_workflow_task(&stack).await;
    let now = stack.now();
    stack
        .apply(Command::Signal(SignalRequest {
            signal_name: "nudge".into(),
            input: payloads("signal"),
            header: None,
            links: Vec::new(),
            request: request("signal", now),
            now,
        }))
        .await;
    let mut command = stack.read(|c| complete_request(now, c, Vec::new())).await;
    if let Command::WorkflowTaskCompleted(request) = &mut command {
        request.inline_workflow_task = Some(CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        });
    }
    stack.apply(command).await;
    assert_eq!(stack.workflow_tasks(), 1, "the inline task was dispatched");
    let started = pending(&stack).await.unwrap().started_event_id;
    assert!(started.is_some());

    stack.advance(Duration::seconds(10));
    stack.sweeper.sweep_once().await;
    let kinds = kinds(&stack).await;
    assert_eq!(
        kinds[kinds.len() - 2..],
        ["WorkflowTaskStarted", "WorkflowTaskTimedOut"]
    );
    assert_eq!(pending(&stack).await.unwrap().attempt, 2);
    assert_eq!(stack.workflow_tasks(), 2);
}

// An eager start's first task is started for the start's caller and dispatched
// nowhere, as v1.31.0 writes no transfer task for it (`create_workflow_util.go`
// @ v1.31.0); it times out like a polled one, and its retry goes through
// matching (`TestEagerWorkflowStart_RetryTaskAfterTimeout`).
#[tokio::test]
async fn an_eager_first_task_is_not_dispatched_and_times_out() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    start_from(
        &stack,
        StartRequest {
            eager_execution_accepted: true,
            reserved_poller_identity: Some(WorkerIdentity("starter".into())),
            ..start_request(stack.now())
        },
    )
    .await;
    assert_eq!(stack.workflow_tasks(), 0, "the eager task was dispatched");
    assert_eq!(pending(&stack).await.unwrap().started_event_id, Some(3));

    stack.advance(Duration::seconds(10));
    stack.sweeper.sweep_once().await;
    let kinds = kinds(&stack).await;
    assert_eq!(
        kinds[kinds.len() - 2..],
        ["WorkflowTaskStarted", "WorkflowTaskTimedOut"]
    );
    assert_eq!(pending(&stack).await.unwrap().attempt, 2);
    assert_eq!(stack.workflow_tasks(), 1);
}

// An effect on another run commits with the source's pending entry, which the
// cross-run delivery resolves later (the backend's tests cover the delivery).
#[tokio::test]
async fn an_effect_on_another_run_commits_with_its_pending_entry() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    start(&stack).await;
    start_workflow_task(&stack).await;
    let before = log.snapshot().len();
    let now = stack.now();
    let command = stack
        .read(|c| {
            complete_request(
                now,
                c,
                vec![WorkflowCommand::SignalExternalWorkflowExecution {
                    target_namespace_id: ids().0,
                    target_namespace: None,
                    target_workflow_id: WorkflowId("other".into()),
                    target_run_id: None,
                    signal_name: "s".into(),
                    input: Payloads::default(),
                    header: None,
                    control: String::new(),
                }],
            )
        })
        .await;
    stack
        .update(move |c, ctx| Ok(c.apply(command.clone(), ctx).map(|_| ())?))
        .await
        .unwrap();
    assert!(log.snapshot().len() > before);
    let pending = stack
        .read(|c| c.state().unwrap().unwrap().pending_external_signals.len())
        .await;
    assert_eq!(pending, 1);
}

async fn status(stack: &Stack) -> ExecutionStatus {
    stack.read(|c| c.state().unwrap().unwrap().status).await
}

/// Start a run with `timeouts` applied, then complete its first task with
/// nothing to do, so the run waits with no task pending.
async fn waiting_run(stack: &Stack, timeouts: impl FnOnce(&mut StartRequest)) {
    let mut request = start_request(stack.now());
    timeouts(&mut request);
    start_from(stack, request).await;
    start_workflow_task(stack).await;
    complete_workflow_task(stack, Vec::new()).await;
}

// The run timeout counts from the run's start and closes it as timed out
// (service/history/timer_queue_active_task_executor.go, executeWorkflowRunTimeoutTask
// @ v1.31.0).
#[tokio::test]
async fn a_run_timeout_closes_the_run_at_its_deadline() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    waiting_run(&stack, |r| {
        r.workflow_run_timeout = Some(Duration::seconds(30))
    })
    .await;

    stack.advance(Duration::seconds(29));
    stack.sweeper.sweep_once().await;
    assert_eq!(status(&stack).await, ExecutionStatus::Running);

    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(status(&stack).await, ExecutionStatus::TimedOut);
    assert_eq!(
        kinds(&stack).await.last().unwrap(),
        "WorkflowExecutionTimedOut"
    );
}

// The execution timeout counts from the first run of the chain, not this run.
#[tokio::test]
async fn an_execution_timeout_counts_from_the_first_run() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    let first_run_started_at = stack.now() - Duration::seconds(15);
    waiting_run(&stack, |r| {
        r.workflow_execution_timeout = Some(Duration::seconds(20));
        r.first_run_started_at = Some(first_run_started_at);
    })
    .await;

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;
    assert_eq!(status(&stack).await, ExecutionStatus::Running);

    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(status(&stack).await, ExecutionStatus::TimedOut);
}

fn update(stack: &Stack, update_id: &str) -> Command {
    Command::Update(UpdateRequest {
        update_id: update_id.into(),
        update_name: "set".into(),
        input: payloads("update-input"),
        request: request(update_id, stack.now()),
        now: stack.now(),
        limits: tokeira_fastpath::update::update_limits(),
        request_bytes: 0,
        in_flight_request_bytes: 0,
        readmit: false,
    })
}

async fn pending(stack: &Stack) -> Option<tokeira_kernel::PendingWorkflowTask> {
    stack
        .read(|c| c.state().unwrap().unwrap().pending_workflow_task)
        .await
}

// A speculative task nobody starts within five seconds times out on
// schedule-to-start, as v1.31.0's in-memory timer does
// (SpeculativeWorkflowTaskScheduleToStartTimeout, service/history/workflow
// @ v1.31.0).
#[tokio::test]
async fn a_speculative_task_nobody_starts_times_out_after_five_seconds() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    waiting_run(&stack, |_| {}).await;
    stack.apply(update(&stack, "u1")).await;
    let speculative = pending(&stack).await.unwrap();
    assert_eq!(speculative.task_type, WorkflowTaskType::Speculative);
    let before = kinds(&stack).await;

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;
    assert_eq!(pending(&stack).await.unwrap(), speculative);

    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    // The speculative task is written as it times out, and a normal task
    // carries the update on.
    let after = kinds(&stack).await;
    assert_eq!(
        after[before.len()..],
        [
            "WorkflowTaskScheduled",
            "WorkflowTaskTimedOut",
            "WorkflowTaskScheduled"
        ]
    );
    let next = pending(&stack).await.unwrap();
    assert_ne!(next.logical_seq, speculative.logical_seq);
    assert_eq!(next.task_type, WorkflowTaskType::Normal);
}

// A speculative task started before its deadline is past schedule-to-start:
// the deadline passing changes nothing.
#[tokio::test]
async fn a_started_speculative_task_ignores_its_schedule_deadline() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    waiting_run(&stack, |_| {}).await;
    stack.apply(update(&stack, "u1")).await;
    start_workflow_task(&stack).await;
    let started = pending(&stack).await.unwrap();
    let before = kinds(&stack).await;

    stack.advance(Duration::seconds(5));
    stack.sweeper.sweep_once().await;
    assert_eq!(pending(&stack).await.unwrap(), started);
    assert_eq!(kinds(&stack).await, before);
}

/// `schedule_activity` with a heartbeat timeout, a start-to-close timeout and
/// an attempt limit (0 is unlimited), each in seconds.
fn heartbeat_activity(
    heartbeat: i64,
    start_to_close: i64,
    maximum_attempts: u32,
) -> WorkflowCommand {
    let mut command = schedule_activity();
    let WorkflowCommand::ScheduleActivity {
        heartbeat_timeout,
        start_to_close_timeout,
        retry_policy,
        ..
    } = &mut command
    else {
        unreachable!("schedule_activity schedules an activity")
    };
    *heartbeat_timeout = Some(Duration::seconds(heartbeat));
    *start_to_close_timeout = Some(Duration::seconds(start_to_close));
    retry_policy.as_mut().unwrap().maximum_attempts = maximum_attempts;
    command
}

/// A run whose first workflow task scheduled `command`, with the activity's
/// first attempt started.
async fn running_activity(stack: &Stack, command: WorkflowCommand) {
    start(stack).await;
    start_workflow_task(stack).await;
    complete_workflow_task(stack, vec![command]).await;
    start_activity(stack).await;
}

async fn activity(stack: &Stack) -> Option<ActivityState> {
    stack
        .read(|c| c.state().unwrap().unwrap().activities.get("a1").cloned())
        .await
}

async fn heartbeat(
    stack: &Stack,
    details: &str,
    identity: &str,
) -> Result<ActivityHeartbeatOutcome, WorkflowError> {
    let details = payloads(details);
    let identity = WorkerIdentity(identity.into());
    let (outcome, _) = stack
        .typed()
        .update(&reference(), move |c, ctx| {
            Ok(c.record_heartbeat("a1", Some(details.clone()), Some(identity.clone()), ctx))
        })
        .await
        .unwrap();
    outcome
}

/// Whether a failure payload's bytes contain `text`: a message, or the data of
/// a heartbeat payload it carries.
fn mentions(failure: &Payload, text: &str) -> bool {
    failure
        .data
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// The run's `ActivityTaskTimedOut` event: its timeout type, retry state and
/// failure.
async fn timed_out(stack: &Stack) -> (String, RetryState, Payload) {
    stack
        .read(|c| {
            c.history()
                .unwrap()
                .into_iter()
                .find_map(|(event, _)| match event.kind {
                    HistoryEventKind::ActivityTaskTimedOut {
                        timeout_type,
                        retry_state,
                        failure,
                        ..
                    } => Some((timeout_type, retry_state, failure.unwrap())),
                    _ => None,
                })
                .unwrap()
        })
        .await
}

// A heartbeat stores its details, its time and a non-empty worker identity,
// appends no event, and answers the activity's cancel, pause and reset flags
// (recordactivitytaskheartbeat/api.go, mutable_state_impl.go
// UpdateActivityProgress @ v1.31.0).
#[tokio::test]
async fn a_heartbeat_records_progress_without_an_event() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, heartbeat_activity(5, 30, 3)).await;
    let events = kinds(&stack).await;
    let writes = log.snapshot().len();

    stack.advance(Duration::seconds(2));
    let outcome = heartbeat(&stack, "progress-1", "heartbeat-worker")
        .await
        .unwrap();
    assert_eq!(outcome, ActivityHeartbeatOutcome::default());
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.heartbeat_details, Some(payloads("progress-1")));
    assert_eq!(a1.last_heartbeat_at, Some(stack.now()));
    let worker = Some(WorkerIdentity("heartbeat-worker".into()));
    assert_eq!(a1.retry_last_worker_identity, worker);

    // An empty identity leaves the last one in place.
    heartbeat(&stack, "progress-2", "").await.unwrap();
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.heartbeat_details, Some(payloads("progress-2")));
    assert_eq!(a1.retry_last_worker_identity, worker);

    // Each heartbeat is one durable transition and no history event.
    assert_eq!(kinds(&stack).await, events);
    assert_eq!(log.snapshot().len(), writes + 2);
}

// A started attempt that sends no heartbeat within its heartbeat timeout times
// out and is retried, keeping the server's heartbeat-timeout failure as its
// last failure (timer_queue_active_task_executor.go:281-362, common/util.go:95
// @ v1.31.0).
#[tokio::test]
async fn a_silent_attempt_times_out_on_its_heartbeat_and_is_retried() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, heartbeat_activity(5, 30, 3)).await;

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;
    assert_eq!(activity(&stack).await.unwrap().attempt, 1);

    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.attempt, 2);
    let failure = a1.last_failure.unwrap();
    assert_eq!(
        failure.metadata.get("encoding").map(String::as_str),
        Some("temporal/failure+proto")
    );
    assert!(mentions(&failure, "activity Heartbeat timeout"));

    // The retry waits out its one-second backoff, then dispatches attempt 2.
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(
        stack
            .activities()
            .iter()
            .map(|a| a.attempt)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
}

// A heartbeat moves the deadline: the timer armed at the start finds the later
// heartbeat and re-arms at the new deadline instead of timing the attempt out
// (timer_queue_active_task_executor.go:228-241, timer_sequence.go @ v1.31.0).
#[tokio::test]
async fn a_heartbeat_pushes_the_heartbeat_deadline_back() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, heartbeat_activity(5, 30, 3)).await;

    stack.advance(Duration::seconds(3));
    heartbeat(&stack, "progress", "worker").await.unwrap();
    // The deadline armed at the start passes.
    stack.advance(Duration::seconds(2));
    stack.sweeper.sweep_once().await;
    assert_eq!(activity(&stack).await.unwrap().attempt, 1);
    stack.advance(Duration::seconds(2));
    stack.sweeper.sweep_once().await;
    assert_eq!(activity(&stack).await.unwrap().attempt, 1);

    // Five seconds after the heartbeat, the attempt times out.
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    assert_eq!(activity(&stack).await.unwrap().attempt, 2);
}

// When retries are over, the timed-out event's failure carries the last
// heartbeat details, kept across attempts, and has the previous attempt's
// failure as its cause (processSingleActivityTimeoutTask,
// timer_queue_active_task_executor.go:307-345; AddActivityTaskTimedOutEvent,
// mutable_state_impl.go @ v1.31.0).
#[tokio::test]
async fn the_last_timeout_carries_the_heartbeat_details_and_the_previous_failure() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, heartbeat_activity(4, 10, 2)).await;

    // Attempt 1 heartbeats every three seconds until start-to-close ends it.
    for _ in 0..3 {
        stack.advance(Duration::seconds(3));
        heartbeat(&stack, "progress", "worker").await.unwrap();
        stack.sweeper.sweep_once().await;
    }
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.attempt, 2);
    assert!(mentions(
        a1.last_failure.as_ref().unwrap(),
        "activity StartToClose timeout"
    ));

    // Attempt 2 starts after its backoff and never heartbeats.
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;
    start_activity(&stack).await;
    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;

    assert_eq!(activity(&stack).await, None);
    let (timeout_type, retry_state, failure) = timed_out(&stack).await;
    assert_eq!(timeout_type, "Heartbeat");
    assert_eq!(retry_state, RetryState::MaximumAttemptsReached);
    assert!(mentions(&failure, "activity Heartbeat timeout"));
    assert!(mentions(&failure, "activity StartToClose timeout"));
    assert!(mentions(&failure, "progress"));
    let kinds = kinds(&stack).await;
    assert_eq!(
        kinds[kinds.len() - 4..],
        [
            "ActivityTaskScheduled",
            "ActivityTaskStarted",
            "ActivityTaskTimedOut",
            "WorkflowTaskScheduled"
        ]
    );
    assert_eq!(stack.workflow_tasks(), 2);
}

// An attempt that times out with no time left for another before the
// schedule-to-close deadline gives up as a schedule-to-close timeout, with
// v1.31.0's message (timer_queue_active_task_executor.go:316-325 @ v1.31.0).
#[tokio::test]
async fn a_timeout_with_no_time_left_to_retry_gives_up_as_schedule_to_close() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    let mut command = heartbeat_activity(4, 12, 0);
    let WorkflowCommand::ScheduleActivity {
        schedule_to_close_timeout,
        retry_policy,
        ..
    } = &mut command
    else {
        unreachable!("heartbeat_activity schedules an activity")
    };
    *schedule_to_close_timeout = Some(Duration::seconds(12));
    retry_policy.as_mut().unwrap().initial_interval = Duration::seconds(10);
    running_activity(&stack, command).await;

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;

    assert_eq!(activity(&stack).await, None);
    let (timeout_type, retry_state, failure) = timed_out(&stack).await;
    assert_eq!(timeout_type, "ScheduleToClose");
    assert_eq!(retry_state, RetryState::Timeout);
    assert!(mentions(&failure, "Not enough time to schedule next retry"));
}
/// `schedule_activity()` with the given schedule-to-start, schedule-to-close and
/// start-to-close timeouts, in seconds.
fn timed_activity(
    schedule_to_start: Option<i64>,
    schedule_to_close: Option<i64>,
    start_to_close: Option<i64>,
) -> WorkflowCommand {
    let mut command = schedule_activity();
    let WorkflowCommand::ScheduleActivity {
        schedule_to_start_timeout,
        schedule_to_close_timeout,
        start_to_close_timeout,
        ..
    } = &mut command
    else {
        unreachable!("schedule_activity schedules an activity")
    };
    *schedule_to_start_timeout = schedule_to_start.map(Duration::seconds);
    *schedule_to_close_timeout = schedule_to_close.map(Duration::seconds);
    *start_to_close_timeout = start_to_close.map(Duration::seconds);
    command
}

/// A run whose first workflow task scheduled `command`, no attempt started.
async fn waiting_activity(stack: &Stack, command: WorkflowCommand) {
    start(stack).await;
    start_workflow_task(stack).await;
    complete_workflow_task(stack, vec![command]).await;
}

// An attempt no worker starts in time times out as schedule-to-start, which is
// never retried (RetryActivity, mutable_state_impl.go:6250-6265;
// processSingleActivityTimeoutTask, timer_queue_active_task_executor.go:307-325
// @ v1.31.0).
#[tokio::test]
async fn an_attempt_no_worker_starts_times_out_as_schedule_to_start() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    waiting_activity(&stack, timed_activity(Some(5), None, Some(30))).await;

    stack.advance(Duration::seconds(4));
    stack.sweeper.sweep_once().await;
    assert_eq!(activity(&stack).await.unwrap().attempt, 1);
    stack.advance(Duration::seconds(1));
    stack.sweeper.sweep_once().await;

    assert_eq!(activity(&stack).await, None);
    let (timeout_type, retry_state, failure) = timed_out(&stack).await;
    assert_eq!(timeout_type, "ScheduleToStart");
    assert_eq!(retry_state, RetryState::Timeout);
    assert!(mentions(&failure, "activity ScheduleToStart timeout"));
}

// An activity with only a schedule-to-close timeout gets a schedule-to-start
// timeout of the same length; when an attempt that never started reaches both
// at once, schedule-to-start fires first, as v1.31.0 orders equal deadlines by
// timeout type (`TimerSequenceIDs.Less`, timer_sequence.go:394-420 @ v1.31.0).
#[tokio::test]
async fn a_tie_with_schedule_to_close_times_out_as_schedule_to_start() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    waiting_activity(&stack, timed_activity(None, Some(10), None)).await;

    stack.advance(Duration::seconds(10));
    stack.sweeper.sweep_once().await;

    assert_eq!(activity(&stack).await, None);
    let (timeout_type, retry_state, _) = timed_out(&stack).await;
    assert_eq!(timeout_type, "ScheduleToStart");
    assert_eq!(retry_state, RetryState::Timeout);
}

// A started attempt is past its schedule-to-start deadline's reach.
#[tokio::test]
async fn a_started_attempt_ignores_its_schedule_to_start_deadline() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, timed_activity(Some(5), None, Some(30))).await;

    stack.advance(Duration::seconds(6));
    stack.sweeper.sweep_once().await;
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.attempt, 1);
    assert!(a1.started_at.is_some());
}

// Progress sent with a failed attempt is saved as a heartbeat before the retry
// is decided, so the next attempt resumes from it
// (respondactivitytaskfailed/api.go:87-94 @ v1.31.0).
#[tokio::test]
async fn a_failure_saves_its_heartbeat_details_for_the_retry() {
    let log = Arc::new(MemoryLog::new());
    let stack = Stack::open(&log, T0).await;
    running_activity(&stack, schedule_activity()).await;

    stack.advance(Duration::seconds(2));
    let now = stack.now();
    let (outcome, _) = stack
        .typed()
        .update(&reference(), |c, ctx| {
            Ok(c.fail_activity(
                "a1",
                Payload::new(b"boom".to_vec()),
                &ActivityFailure::Application {
                    error_type: "Boom".into(),
                    non_retryable: false,
                    next_retry_delay: None,
                },
                Some(payloads("halfway")),
                Some(WorkerIdentity("worker".into())),
                request("fail-1", now),
                ctx,
            )?)
        })
        .await
        .unwrap();
    assert!(
        matches!(outcome, FailOutcome::Retrying { attempt: 2, .. }),
        "{outcome:?}"
    );
    let a1 = activity(&stack).await.unwrap();
    assert_eq!(a1.heartbeat_details, Some(payloads("halfway")));
    assert_eq!(a1.last_heartbeat_at, Some(now));
}
