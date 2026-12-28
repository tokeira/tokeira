//! Workflow retry admission through command history and persisted successors.
//! Manual and automatic schedule starts share retry defaults and timeout bounds at firing.

use super::*;
use std::sync::atomic::{AtomicI64, Ordering};
use tokeira_clock::Clock;
use tokeira_kernel::{LoadedRun, WorkflowState, WorkflowTaskCompletedRequest};
use tokeira_proto::{
    common::{RetryPolicy, WorkerVersionCapabilities, WorkerVersionStamp},
    history::history_event::Attributes as HistoryAttributes,
    public::temporal::api::{
        command::v1::{self as command, command::Attributes},
        schedule::v1 as schedule,
        workflow::v1 as workflow,
    },
    workflowservice::{self, workflow_service_server::WorkflowService as _},
};
use tokeira_runtime::{
    ActivityTimeoutScannerConfig, NexusCompletionDeps, NexusEndpointRegistry,
    NexusTimeoutScannerConfig, NoopNexusHttpClient, OverlapPolicy, RuntimeShutdownHandle,
    ScheduleChange, SchedulePatch, StartedWorkflowTask, TriggerImmediately,
};
use tokeira_types::QueueKey;
use tonic::Request;

use crate::{
    grpc::{
        translate::{proto_command_to_workflow_command, start_request_to_edge},
        workflow_service::WorkflowServiceGrpc,
    },
    translate::{history_serializer::history_event_to_proto, schedule as schedule_translate},
};

#[derive(Debug, Default)]
pub(super) struct TestClock(AtomicI64);

impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(self.0.load(Ordering::SeqCst))
    }
}

impl TestClock {
    pub(super) fn advance(&self, milliseconds: i64) {
        self.0.fetch_add(milliseconds, Ordering::SeqCst);
    }
}

/// A runtime over `store` that owns the only home there is, or none.
pub(super) async fn runtime_over(
    store: Arc<InMemoryStore>,
    clock: Arc<TestClock>,
    owns_the_home: bool,
) -> Arc<TokeiraRuntime<InMemoryStore>> {
    let mut runtime = TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        1,
        "owner".into(),
        "node".into(),
        owns_the_home,
        None,
        clock,
    );
    runtime.shutdown_wft_timeout_scanner().await.unwrap();
    runtime.shutdown_workflow_timeout_scanner().await.unwrap();
    runtime.shutdown_activity_timeout_scanner().await.unwrap();
    runtime.shutdown_nexus_timeout_scanner().await.unwrap();
    Arc::new(runtime)
}

pub(super) async fn fixture() -> (
    WorkflowService,
    Arc<TokeiraRuntime<InMemoryStore>>,
    Arc<TestClock>,
) {
    let clock = Arc::new(TestClock::default());
    let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    let runtime = runtime_over(store.clone(), clock.clone(), true).await;
    let cache = Arc::new(InMemoryNamespaceCache::new());
    cache.insert(ResolvedNamespace::default()).await.unwrap();
    // The store decides when a schedule is due, so it has the clock that the test moves.
    let schedules = Arc::new(tokeira_runtime::ScheduleStore::new(
        store.clone(),
        "node",
        true,
        RuntimeShutdownHandle::new(),
    ));
    let mut service = WorkflowService::new(
        Arc::new(RuntimeAdapter::new(runtime.clone())),
        Arc::new(NoopResolver),
        Arc::new(EmptyVisibilityApi),
        store,
        Arc::new(InMemoryOperatorApi::new("local", "0.1.0+test0001")),
        cache.clone(),
        Arc::new(EdgeInterceptors::permissive(cache).with_clock(clock.clone())),
        PollerRegistry::default(),
        crate::PendingQueryStore::default(),
        runtime.broker(),
        LongPollGate::new(None),
        Arc::new(LocalOnlyRouter),
    );
    service.schedule_store = schedules;
    (service, runtime, clock)
}

fn wire_start() -> workflowservice::StartWorkflowExecutionRequest {
    workflowservice::StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "parent".into(),
        workflow_type: Some(tokeira_proto::common::WorkflowType {
            name: "workflow".into(),
        }),
        task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn worker_poll<T>(request: T) -> Request<T> {
    let mut request = Request::new(request);
    request.set_timeout(std::time::Duration::from_secs(70));
    request
}

// These deprecated fields are still part of the public poll and history contract.
#[allow(deprecated)]
#[tokio::test(start_paused = true)]
async fn worker_history_opted_out_polls_reach_both_task_starts() {
    let capabilities = WorkerVersionCapabilities {
        build_id: "b".into(),
        use_versioning: false,
        ..Default::default()
    };
    let stamp = WorkerVersionStamp {
        build_id: "b".into(),
        use_versioning: false,
    };
    for default_retry in [true, false] {
        let (service, runtime, clock) = fixture().await;
        let grpc = WorkflowServiceGrpc::new(service);
        let start = wire_start();
        let run = grpc
            .start_workflow_execution(Request::new(start.clone()))
            .await
            .unwrap()
            .into_inner();
        let schedule = command::Command {
            command_type: tokeira_proto::enums::CommandType::ScheduleActivityTask as i32,
            attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(
                command::ScheduleActivityTaskCommandAttributes {
                    activity_id: "a".into(),
                    activity_type: Some(tokeira_proto::common::ActivityType {
                        name: "activity".into(),
                    }),
                    task_queue: start.task_queue.clone(),
                    start_to_close_timeout: Some(prost_types::Duration {
                        seconds: 60,
                        nanos: 0,
                    }),
                    use_workflow_build_id: true,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        if default_retry {
            let task = grpc
                .poll_workflow_task_queue(worker_poll(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: start.namespace.clone(),
                        task_queue: start.task_queue.clone(),
                        identity: "worker".into(),
                        worker_version_capabilities: Some(capabilities.clone()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            grpc.respond_workflow_task_completed(Request::new(
                workflowservice::RespondWorkflowTaskCompletedRequest {
                    namespace: start.namespace.clone(),
                    task_token: task.task_token,
                    identity: "worker".into(),
                    commands: vec![schedule],
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        } else {
            // Public schedules always receive a retry policy. Seed a policy-free
            // activity so its start must come from the poll alone, before any reply
            // (service/history/api/command_attr_validator.go:99-100 and
            // service/history/workflow/mutable_state_impl.go:4387-4419 @ v1.32.0).
            let task = poll(&runtime).await.unwrap();
            let mut command = proto_command_to_workflow_command(schedule, "default").unwrap();
            let WorkflowCommand::ScheduleActivity { retry_policy, .. } = &mut command else {
                unreachable!()
            };
            *retry_policy = None;
            complete(&runtime, task, vec![command], clock.now()).await;
        }
        let activity = grpc
            .poll_activity_task_queue(worker_poll(workflowservice::PollActivityTaskQueueRequest {
                namespace: start.namespace.clone(),
                task_queue: start.task_queue.clone(),
                identity: "worker".into(),
                worker_version_capabilities: Some(capabilities.clone()),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(
            !activity.task_token.is_empty(),
            "default_retry={default_retry}"
        );
        if default_retry {
            grpc.respond_activity_task_completed(Request::new(
                workflowservice::RespondActivityTaskCompletedRequest {
                    namespace: start.namespace.clone(),
                    task_token: activity.task_token,
                    identity: "worker".into(),
                    worker_version: Some(stamp.clone()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        }
        let history = grpc
            .get_workflow_execution_history(Request::new(
                workflowservice::GetWorkflowExecutionHistoryRequest {
                    namespace: start.namespace,
                    execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: start.workflow_id,
                        run_id: run.run_id,
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap();
        let attributes = || {
            history
                .events
                .iter()
                .filter_map(|event| event.attributes.as_ref())
        };
        if default_retry {
            assert!(attributes().any(|a| matches!(a,
                HistoryAttributes::WorkflowTaskStartedEventAttributes(start)
                if start.worker_version.as_ref() == Some(&stamp) && start.build_id_redirect_counter == 0)));
        }
        assert!(
            attributes().any(|a| matches!(a,
            HistoryAttributes::ActivityTaskScheduledEventAttributes(schedule)
            if schedule.use_workflow_build_id && schedule.retry_policy.is_some() == default_retry))
        );
        assert!(attributes().any(|a| matches!(a,
            HistoryAttributes::ActivityTaskStartedEventAttributes(start)
            if start.worker_version.as_ref() == Some(&stamp) && start.build_id_redirect_counter == 0)));
    }
}

fn command(child: bool, retry_policy: Option<RetryPolicy>) -> WorkflowCommand {
    let start = wire_start();
    let attributes = if child {
        Attributes::StartChildWorkflowExecutionCommandAttributes(
            command::StartChildWorkflowExecutionCommandAttributes {
                workflow_id: "child".into(),
                workflow_type: start.workflow_type,
                task_queue: start.task_queue,
                retry_policy,
                ..Default::default()
            },
        )
    } else {
        Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
            command::ContinueAsNewWorkflowExecutionCommandAttributes {
                workflow_type: start.workflow_type,
                task_queue: start.task_queue,
                retry_policy,
                ..Default::default()
            },
        )
    };
    proto_command_to_workflow_command(
        command::Command {
            attributes: Some(attributes),
            ..Default::default()
        },
        "default",
    )
    .unwrap()
}

fn partial_policy() -> RetryPolicy {
    RetryPolicy {
        maximum_attempts: 3,
        ..Default::default()
    }
}

fn defaulted_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        backoff_coefficient: 2.0,
        maximum_interval: Some(prost_types::Duration {
            seconds: 100,
            nanos: 0,
        }),
        maximum_attempts: 3,
        non_retryable_error_types: Vec::new(),
    }
}

fn queue() -> QueueKey {
    QueueKey {
        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName("queue".into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

async fn poll(runtime: &TokeiraRuntime<InMemoryStore>) -> Option<StartedWorkflowTask> {
    runtime.republish_queue(queue(), 64).await.unwrap();
    runtime
        .poll_workflow_task(
            queue(),
            WorkerIdentity("worker".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap()
}

async fn complete(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
    now: OffsetDateTime,
) {
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            token: task.token,
            identity: WorkerIdentity("worker".into()),
            commands,
            client_discards_speculative_with_events: false,
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: Default::default(),
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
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
        .await
        .unwrap();
}

async fn state(runtime: &TokeiraRuntime<InMemoryStore>, key: RunKey) -> WorkflowState {
    let LoadedRun::Existing(state) = runtime.repo().load_run(key).await.unwrap() else {
        panic!("persisted run")
    };
    state
}

async fn started_attributes(
    runtime: &TokeiraRuntime<InMemoryStore>,
    key: RunKey,
) -> tokeira_proto::history::WorkflowExecutionStartedEventAttributes {
    let event = runtime
        .repo()
        .read_history_event(key, 1)
        .await
        .unwrap()
        .unwrap();
    let Some(HistoryAttributes::WorkflowExecutionStartedEventAttributes(attrs)) =
        history_event_to_proto(&event).attributes
    else {
        panic!("started event")
    };
    attrs
}

async fn started_policy(
    runtime: &TokeiraRuntime<InMemoryStore>,
    key: RunKey,
) -> Option<RetryPolicy> {
    started_attributes(runtime, key).await.retry_policy
}

async fn command_run(child: bool, policy: Option<RetryPolicy>, check_history: bool) {
    let (_service, runtime, clock) = fixture().await;
    let context = EdgeContext {
        request_id: crate::request_id::RequestId::new("start"),
        claims: None,
        auth_principal: None,
        namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
        received_at: clock.now(),
        is_long_poll: false,
    };
    let start = crate::translate::to_internal::start_request(
        start_request_to_edge(wire_start()).unwrap(),
        &context,
        clock.now(),
    )
    .unwrap();
    let parent = start.run_key;
    runtime.start_workflow(start).await.unwrap();
    let task = poll(&runtime).await.unwrap();
    clock.advance(2_000);
    complete(
        &runtime,
        task,
        vec![command(child, policy.clone())],
        clock.now(),
    )
    .await;
    let history = runtime.repo().read_history(parent, 0, 64).await.unwrap();
    let mut recorded = None;
    let mut successor = None;
    for event in &history {
        match history_event_to_proto(event).attributes {
            Some(HistoryAttributes::StartChildWorkflowExecutionInitiatedEventAttributes(attrs)) => {
                recorded = Some(attrs.retry_policy)
            }
            Some(HistoryAttributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs)) => {
                recorded = Some(match &event.kind {
                    tokeira_kernel::HistoryEventKind::WorkflowExecutionContinuedAsNew {
                        retry_policy,
                        ..
                    } => retry_policy.as_ref().map(|policy| RetryPolicy {
                        initial_interval: Some(
                            tokeira_proto::conversions::common::to_proto_duration(
                                policy.initial_interval,
                            ),
                        ),
                        backoff_coefficient: policy.backoff_coefficient,
                        maximum_interval: policy
                            .maximum_interval
                            .map(tokeira_proto::conversions::common::to_proto_duration),
                        maximum_attempts: policy.maximum_attempts as i32,
                        non_retryable_error_types: policy.non_retryable_error_types.clone(),
                    }),
                    _ => unreachable!(),
                });
                successor = Some(RunId(
                    uuid::Uuid::parse_str(&attrs.new_execution_run_id).unwrap(),
                ));
            }
            _ => {}
        }
    }
    let task = loop {
        let task = poll(&runtime).await.unwrap();
        if task.run_key != parent {
            break task;
        }
        complete(&runtime, task, Vec::new(), clock.now()).await;
    };
    let key = task.run_key;
    let stored = state(&runtime, key).await;
    if let Some(successor) = successor {
        assert_eq!(stored.run_id, successor);
    }
    let expected = policy.as_ref().map(|_| defaulted_policy());
    if check_history {
        assert_eq!(recorded.unwrap(), expected);
        assert_eq!(started_policy(&runtime, key).await, expected);
        assert_eq!(
            stored.retry_policy.as_ref().map(|p| p.initial_interval),
            policy.as_ref().map(|_| Duration::seconds(1))
        );
    }
    clock.advance(2_000);
    complete(
        &runtime,
        task,
        vec![WorkflowCommand::FailWorkflow {
            failure: Payload::new(b"failure"),
        }],
        clock.now(),
    )
    .await;
    let history = runtime.repo().read_history(key, 0, 64).await.unwrap();
    let failed = history
        .iter()
        .find_map(|event| match history_event_to_proto(event).attributes {
            Some(HistoryAttributes::WorkflowExecutionFailedEventAttributes(attrs)) => Some(attrs),
            _ => None,
        })
        .unwrap();
    if policy.is_none() {
        assert!(failed.new_execution_run_id.is_empty());
        assert_eq!(
            failed.retry_state,
            tokeira_proto::enums::RetryState::RetryPolicyNotSet as i32
        );
        return;
    }
    let retry_id = RunId(uuid::Uuid::parse_str(&failed.new_execution_run_id).unwrap());
    let retry_key = RunKey::derive(stored.namespace_id, &stored.workflow_id, retry_id);
    let retry = state(&runtime, retry_key).await;
    assert_eq!(retry.workflow_start_delay, Some(Duration::seconds(1)));
    assert_eq!(
        started_policy(&runtime, retry_key).await,
        Some(defaulted_policy())
    );
    assert!(poll(&runtime).await.is_none());
    clock.advance(999);
    assert!(poll(&runtime).await.is_none());
    clock.advance(1);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let mut dispatched = None;
    for _ in 0..1000 {
        if let Some(task) = poll(&runtime).await {
            dispatched = Some(task.run_key);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(dispatched, Some(retry_key));
}

// Defaults precede both persisted events: service/history/api/command_attr_validator.go:521,570-582;
// service/history/historybuilder/event_factory.go:851-867;
// service/history/transfer_queue_active_task_executor.go:1703-1712 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn child_retry_defaults_reach_history() {
    command_run(true, Some(partial_policy()), true).await;
}

// The first retry uses the default initial interval: common/retrypolicy/retry_policy.go:76-100;
// common/backoff/retry.go:176-183 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn child_retry_defaults_wait_one_second() {
    command_run(true, Some(partial_policy()), false).await;
}

// The normalized command is the successor's start request:
// service/history/api/command_attr_validator.go:447,570-582;
// service/history/workflow/mutable_state_impl.go:2738-2749 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn continue_as_new_retry_defaults_reach_history() {
    command_run(false, Some(partial_policy()), true).await;
}

// common/retrypolicy/retry_policy.go:76-100; common/backoff/retry.go:176-183 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn continue_as_new_retry_defaults_wait_one_second() {
    command_run(false, Some(partial_policy()), false).await;
}

// An absent command policy disables retries: service/history/api/command_attr_validator.go:574-576;
// service/history/workflow/mutable_state_impl.go:2738-2749 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn commands_without_retry_policy_remain_non_retrying() {
    command_run(true, None, true).await;
    command_run(false, None, true).await;
}

// EnsureDefaults changes only zero fields: common/retrypolicy/retry_policy.go:84-100 @ v1.32.0.
#[test]
fn workflow_retry_defaults_preserve_explicit_and_unlimited_policies() {
    for child in [false, true] {
        for attempts in [0, 1, 7] {
            let policy = RetryPolicy {
                initial_interval: Some(prost_types::Duration {
                    seconds: 3,
                    nanos: 4,
                }),
                maximum_interval: Some(prost_types::Duration {
                    seconds: 27,
                    nanos: 8,
                }),
                backoff_coefficient: 1.5,
                maximum_attempts: attempts,
                non_retryable_error_types: vec!["Permanent".into()],
            };
            let converted = command(child, Some(policy.clone()));
            let wire = crate::grpc::translate::workflow_command_to_proto(&converted).unwrap();
            let actual = match wire.attributes.unwrap() {
                Attributes::StartChildWorkflowExecutionCommandAttributes(attrs) => {
                    attrs.retry_policy
                }
                Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs) => {
                    attrs.retry_policy
                }
                _ => panic!("workflow command"),
            };
            assert_eq!(actual, Some(policy));
        }
    }
}

pub(super) fn schedule(policy: Option<RetryPolicy>) -> schedule::Schedule {
    let start = wire_start();
    schedule::Schedule {
        spec: Some(schedule::ScheduleSpec {
            interval: vec![schedule::IntervalSpec {
                interval: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                phase: None,
            }],
            ..Default::default()
        }),
        action: Some(schedule::ScheduleAction {
            action: Some(schedule::schedule_action::Action::StartWorkflow(
                workflow::NewWorkflowExecutionInfo {
                    workflow_id: "scheduled".into(),
                    workflow_type: start.workflow_type,
                    task_queue: start.task_queue,
                    retry_policy: policy,
                    ..Default::default()
                },
            )),
        }),
        ..Default::default()
    }
}

async fn fire_schedule(
    service: &WorkflowService,
    runtime: &Arc<TokeiraRuntime<InMemoryStore>>,
    id: &tokeira_runtime::ScheduleId,
    clock: &TestClock,
    engine: bool,
) {
    let store = &service.schedule_store;
    let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
    if engine {
        // One interval of the schedule.
        clock.advance(60_000);
        store.run_due(runtime).await.unwrap();
    } else {
        service
            .apply_schedule_patch(
                namespace,
                id,
                SchedulePatch {
                    trigger_immediately: Some(TriggerImmediately {
                        overlap_policy: None,
                        scheduled_time: None,
                    }),
                    ..Default::default()
                },
                "",
            )
            .await
            .unwrap();
        store.settle().await;
    }
    let fired = store.describe(namespace, id).await.unwrap();
    assert_eq!(fired.info.action_count, 1);
}

async fn check_scheduled_timeouts(execution: i64, run: Option<i64>, expected_run: Option<i64>) {
    let wire = |seconds| prost_types::Duration { seconds, nanos: 0 };
    let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
    for engine in [false, true] {
        let (service, runtime, clock) = fixture().await;
        let mut schedule = schedule(None);
        let start = schedule_translate::start_workflow_action_mut(Some(&mut schedule)).unwrap();
        start.workflow_execution_timeout = Some(wire(execution));
        start.workflow_run_timeout = run.map(wire);
        let (_, id, entry, _) = schedule_translate::create_schedule_request_to_edge(
            workflowservice::CreateScheduleRequest {
                namespace: "default".into(),
                schedule_id: "schedule".into(),
                schedule: Some(schedule),
                ..Default::default()
            },
            namespace,
            clock.now(),
        )
        .unwrap();
        service.schedule_store.create(entry).await.unwrap();
        fire_schedule(&service, &runtime, &id, &clock, engine).await;
        let task = poll(&runtime).await.unwrap();
        let attrs = started_attributes(&runtime, task.run_key).await;
        assert_eq!(attrs.workflow_run_timeout, expected_run.or(run).map(wire));
        assert_eq!(attrs.workflow_execution_timeout, Some(wire(execution)));
        let deadlines = runtime.workflow_timeout_tracking().snapshot();
        assert_eq!(deadlines.len(), usize::from(expected_run.is_some()));
        for deadline in deadlines {
            assert_eq!(deadline.run_key, task.run_key);
            assert_eq!(
                deadline.workflow_execution_timeout,
                (execution > 0).then(|| Duration::seconds(execution))
            );
            assert_eq!(
                deadline.workflow_run_timeout,
                expected_run.map(Duration::seconds)
            );
            assert_eq!(
                tokeira_runtime::evaluate_workflow_timeout(&deadline, clock.now()),
                None
            );
        }
        let stored = service
            .schedule_store
            .describe(namespace, &id)
            .await
            .unwrap()
            .action
            .start_workflow
            .unwrap();
        assert_eq!(
            stored.workflow_execution_timeout,
            Some(Duration::seconds(execution))
        );
        assert_eq!(stored.workflow_run_timeout, run.map(Duration::seconds));
    }
}

#[tokio::test(start_paused = true)]
async fn scheduled_run_is_bounded_by_execution_when_fired() {
    check_scheduled_timeouts(30, Some(90), Some(30)).await;
    check_scheduled_timeouts(90, Some(30), Some(30)).await;
    check_scheduled_timeouts(30, None, Some(30)).await;
}

#[tokio::test(start_paused = true)]
async fn scheduled_zero_limits_do_not_expire_at_start() {
    check_scheduled_timeouts(0, Some(0), None).await;
    check_scheduled_timeouts(0, None, None).await;
    check_scheduled_timeouts(0, Some(30), Some(30)).await;
    check_scheduled_timeouts(30, Some(0), Some(30)).await;
}

async fn scheduled_retry_defaults(updated: bool, engine: bool) {
    let explicit = RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 3,
            nanos: 5,
        }),
        backoff_coefficient: 1.5,
        maximum_interval: Some(prost_types::Duration {
            seconds: 20,
            nanos: 7,
        }),
        maximum_attempts: 0,
        non_retryable_error_types: vec!["Permanent".into()],
    };
    for policy in [Some(partial_policy()), Some(explicit), None] {
        let (service, runtime, clock) = fixture().await;
        let (_, id, entry, _) = schedule_translate::create_schedule_request_to_edge(
            workflowservice::CreateScheduleRequest {
                namespace: "default".into(),
                schedule_id: "schedule".into(),
                schedule: Some(schedule(if updated { None } else { policy.clone() })),
                ..Default::default()
            },
            tokeira_types::DEFAULT_NAMESPACE_ID,
            clock.now(),
        )
        .unwrap();
        service.schedule_store.create(entry).await.unwrap();
        let update_time = updated.then(|| clock.now());
        if let Some(now) = update_time {
            let (_, _, _, replacement) = schedule_translate::update_schedule_request_to_edge(
                workflowservice::UpdateScheduleRequest {
                    namespace: "default".into(),
                    schedule_id: id.0.clone(),
                    schedule: Some(schedule(policy.clone())),
                    ..Default::default()
                },
                tokeira_types::DEFAULT_NAMESPACE_ID,
                now,
            )
            .unwrap();
            let update = ScheduleChange::Update {
                replacement: Box::new(replacement),
                replace_attributes: false,
            };
            service
                .schedule_store
                .submit_change(
                    &runtime,
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    &id,
                    update,
                    "",
                )
                .await
                .unwrap();
            service.schedule_store.settle().await;
        }
        fire_schedule(&service, &runtime, &id, &clock, engine).await;
        let task = poll(&runtime).await.unwrap();
        assert_eq!(
            started_policy(&runtime, task.run_key).await,
            policy
                .as_ref()
                .map(|policy| if policy.initial_interval.is_none() {
                    defaulted_policy()
                } else {
                    policy.clone()
                })
        );
        let entry = service
            .schedule_store
            .describe(tokeira_types::DEFAULT_NAMESPACE_ID, &id)
            .await
            .unwrap();
        // Only a full update sets this time. Neither trigger path moves
        // it (service/worker/scheduler/workflow.go:465-518,1027 @ v1.32.0).
        assert_eq!(entry.info.update_time, update_time);
        let stored = entry.action.start_workflow.unwrap().retry_policy;
        assert_eq!(
            stored.as_ref().map(|p| p.backoff_coefficient),
            policy.as_ref().map(|p| p.backoff_coefficient)
        );
    }
}

// Schedule authoring retains unset fields; firing uses frontend start admission:
// service/frontend/workflow_handler.go:3859,3929-3978,4649-4653,625-627;
// chasm/lib/workflow/validator.go:87-95;
// service/worker/scheduler/activities.go:67-74 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn created_schedule_retry_defaults_apply_when_fired() {
    scheduled_retry_defaults(false, false).await;
}

// The updated action follows the same firing path: service/frontend/workflow_handler.go:4649-4653;
// service/worker/scheduler/activities.go:67-74 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn updated_schedule_retry_defaults_apply_when_fired() {
    scheduled_retry_defaults(true, false).await;
}

// Both scheduler implementations start through frontend admission:
// service/worker/scheduler/activities.go:67-74;
// chasm/lib/scheduler/invoker_tasks.go:673-698 @ v1.32.0.
#[tokio::test(start_paused = true)]
async fn schedule_engine_retry_defaults_apply_when_fired() {
    scheduled_retry_defaults(false, true).await;
    scheduled_retry_defaults(true, true).await;
}

// A trigger is a schedule action, not a change to the schedule: v1.32.0
// moves the conflict token for a patch's pause and unpause only
// (`processPatch`, `service/worker/scheduler/workflow.go:465-518 @ v1.32.0`),
// so an update with the token read before a trigger still succeeds, and
// one with the token read before a pause does not.
#[tokio::test(start_paused = true)]
async fn only_a_pause_or_unpause_in_a_patch_moves_the_conflict_token() {
    let (service, _runtime, clock) = fixture().await;
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let (_, id, entry, _) = schedule_translate::create_schedule_request_to_edge(
        workflowservice::CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "schedule".into(),
            schedule: Some(schedule(None)),
            ..Default::default()
        },
        namespace_id,
        clock.now(),
    )
    .unwrap();
    let token = service.schedule_store.create(entry).await.unwrap();
    let patch = |pause: Option<&str>| SchedulePatch {
        trigger_immediately: pause.is_none().then_some(TriggerImmediately {
            overlap_policy: Some(OverlapPolicy::AllowAll),
            scheduled_time: None,
        }),
        backfill_request: Vec::new(),
        pause: pause.map(str::to_owned),
        unpause: None,
    };

    service
        .apply_schedule_patch(namespace_id, &id, patch(None), "")
        .await
        .unwrap();
    service.schedule_store.settle().await;
    let triggered = service
        .schedule_store
        .describe(namespace_id, &id)
        .await
        .unwrap();
    assert_eq!(triggered.info.action_count, 1);
    assert_eq!(triggered.conflict_token, token);

    service
        .apply_schedule_patch(namespace_id, &id, patch(Some("held")), "")
        .await
        .unwrap();
    service.schedule_store.settle().await;
    let refused = service.submit_schedule_change(
        namespace_id,
        &id,
        ScheduleChange::Update {
            replacement: Box::new(triggered),
            replace_attributes: false,
        },
        "",
    );
    assert!(matches!(
        refused.await,
        Err(tokeira_runtime::ScheduleError::StaleConflictToken)
    ));

    // A pause and an unpause in one patch move the token once each, and the
    // unpause, applied last, decides the state
    // (`service/worker/scheduler/workflow.go:508-517 @ v1.32.0`).
    let paused = service
        .schedule_store
        .describe(namespace_id, &id)
        .await
        .unwrap();
    let both = SchedulePatch {
        pause: Some("held".into()),
        unpause: Some("released".into()),
        ..patch(Some("held"))
    };
    service
        .apply_schedule_patch(namespace_id, &id, both, "")
        .await
        .unwrap();
    service.schedule_store.settle().await;
    let released = service
        .schedule_store
        .describe(namespace_id, &id)
        .await
        .unwrap();
    let number = |token: &[u8]| u64::from_be_bytes(token.try_into().unwrap());
    assert_eq!(
        number(&released.conflict_token),
        number(&paused.conflict_token) + 2
    );
    assert!(!released.state.paused);
    assert_eq!(released.state.notes, "released");
}
