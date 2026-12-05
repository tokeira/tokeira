//! The workflow component driven through the real CHASM engine over the durable
//! store: a one-activity workflow with a retry, a timer, a workflow-task timeout,
//! a refused out-of-scope effect, and the run rebuilt from the log alone.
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
        ActivityDispatch, FailOutcome, FastPathLibrary, WorkflowRun, WorkflowTaskDispatch,
        activity_dispatch_type, staleness_disagreements, workflow_task_dispatch_type,
    },
};
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartMode, ActivityStartRequest, Command,
    ContinueAsNewAdvicePolicy, StartRequest, StartWorkflowTaskRequest, WorkflowCommand,
    WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits,
};
use tokeira_runtime::{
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
        let (store, _) = DurableNodeStore::open(
            log.clone(),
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
    let (_, _, _, run_key) = ids();
    let now = stack.now();
    stack
        .typed()
        .start_with(
            key(),
            WorkflowRun::initial(&run_key).unwrap(),
            Some("start".into()),
            BusinessIdPolicy::default(),
            move |c, ctx| Ok(c.start(start_request(now), ctx).map(|_| ())?),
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

// An effect outside stage 1 is refused, and the refusal commits nothing.
#[tokio::test]
async fn an_out_of_scope_effect_is_refused_and_nothing_commits() {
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
    let error = stack
        .update(move |c, ctx| Ok(c.apply(command.clone(), ctx).map(|_| ())?))
        .await
        .unwrap_err();
    assert!(matches!(error, ChasmError::Unsupported(_)), "{error:?}");
    assert_eq!(log.snapshot().len(), before);
}
