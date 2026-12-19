//! Direct service tests for explicit progress, stack isolation and teardown.

use super::*;
use prost::Message;
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokeira_proto::{
    common,
    enums::{CommandType, EventType},
    public::temporal::api::command::v1 as command,
    taskqueue,
    workflowservice::{self as api, workflow_service_server::WorkflowService as _},
};
use tokeira_runtime::{task_queue_config::TaskQueueConfigStore, test_clock::TestClock};
use tokeira_types::{RandomIdentities, SeededIdentities};
use tonic::Request;

#[test]
fn manual_stacks_load_native_roots_once_across_runtimes() {
    for seed in 0..4 {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let stack = stack(seed).await;
            assert_eq!(
                tokeira_runtime::nexus_http::manual_http_client_build_count(),
                1
            );
            stack.tasks.cancel_and_join().await;
        });
    }
}

async fn stack(seed: u64) -> ManualStack {
    build_manual_stack(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(seed)),
    )
    .await
    .expect("manual stack")
}

async fn start(stack: &ManualStack, id: &str, timeout: i64) -> String {
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: id.into(),
            request_id: format!("start-{id}"),
            workflow_type: Some(common::WorkflowType {
                name: "manual".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: id.into(),
                ..Default::default()
            }),
            workflow_execution_timeout: Some(prost_types::Duration {
                seconds: timeout,
                nanos: 0,
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 3,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("start workflow")
        .into_inner()
        .run_id
}

async fn history(stack: &ManualStack, id: &str) -> Vec<tokeira_proto::history::HistoryEvent> {
    stack
        .workflow
        .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: id.into(),
                run_id: String::new(),
            }),
            ..Default::default()
        }))
        .await
        .expect("history")
        .into_inner()
        .history
        .expect("history events")
        .events
}

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one: the edge
/// refuses a task poll without a deadline.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(Duration::from_secs(70));
    request
}

async fn poll(stack: &ManualStack, id: &str) -> api::PollWorkflowTaskQueueResponse {
    stack
        .workflow
        .poll_workflow_task_queue(worker_poll(api::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_queue: Some(taskqueue::TaskQueue {
                name: id.into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .expect("poll workflow")
        .into_inner()
}

async fn complete(
    stack: &ManualStack,
    task: api::PollWorkflowTaskQueueResponse,
    commands: Vec<command::Command>,
) {
    stack
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: task.task_token,
            commands,
            ..Default::default()
        }))
        .await
        .expect("complete workflow task");
}

fn count(events: &[tokeira_proto::history::HistoryEvent], kind: EventType) -> usize {
    events
        .iter()
        .filter(|e| e.event_type == kind as i32)
        .count()
}

struct FailingSink(Arc<AtomicU64>);

#[async_trait]
impl ProjectionSink for FailingSink {
    async fn apply(
        &self,
        _: &tokeira_storage::ProjectionRecord,
        _: u32,
    ) -> anyhow::Result<tokeira_projection::ApplyOutcome> {
        self.0.fetch_add(1, Ordering::Relaxed);
        anyhow::bail!("offline")
    }
}

#[tokio::test(start_paused = true)]
async fn manual_projection_retains_deadlines_until_the_home_changes() {
    let log = InMemoryStore::default();
    let stack = build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(7)),
        ManualOptions {
            store: Some(log.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    start(&stack, "poison", 120).await;
    let calls = Arc::new(AtomicU64::new(0));
    let generation = Arc::new(AtomicU64::new(1));
    let mut driver = ProjectionPass {
        supervisor: ProjectorSupervisor {
            log,
            sink: {
                let calls = calls.clone();
                move || FailingSink(calls.clone())
            },
            partitions: 16,
            fanout: 1,
            page_size: tokeira_projection::PAGE_SIZE,
            homes: {
                let generation = generation.clone();
                move |_| {
                    Some(ProjectorHome {
                        generation: generation.load(Ordering::Relaxed),
                        cancel: CancellationToken::new(),
                    })
                }
            },
        },
        running: BTreeMap::new(),
        cancel: CancellationToken::new(),
    };
    for _ in 0..11 {
        driver.run_once().await;
    }
    assert_eq!(calls.load(Ordering::Relaxed), 10);
    tokio::time::advance(Duration::from_secs(3)).await;
    driver.run_once().await;
    assert_eq!(calls.load(Ordering::Relaxed), 11);
    generation.store(2, Ordering::Relaxed);
    driver.run_once().await;
    assert_eq!(calls.load(Ordering::Relaxed), 12);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn idle_time_does_not_run_workflow_timeout_or_projection() {
    let mut stack = stack(7).await;
    let observer = stack.tasks.observer();
    // Only the configured request lanes are alive after startup has completed.
    assert_eq!(
        observer.remaining_tasks(),
        tokeira_runtime::RuntimeConfig::default().lane_count
    );
    start(&stack, "expiration", 2).await;
    tokio::time::advance(Duration::from_secs(120)).await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        0
    );
    let list = || {
        Request::new(api::ListWorkflowExecutionsRequest {
            namespace: "default".into(),
            page_size: 10,
            ..Default::default()
        })
    };
    assert!(
        stack
            .workflow
            .list_workflow_executions(list())
            .await
            .unwrap()
            .into_inner()
            .executions
            .is_empty()
    );
    stack.passes.workflow_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        1
    );
    stack.passes.workflow_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        1
    );
    stack.passes.projection.run_once().await;
    assert_eq!(
        stack
            .workflow
            .list_workflow_executions(list())
            .await
            .unwrap()
            .into_inner()
            .executions
            .len(),
        1
    );
    stack.tasks.cancel_and_join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn timer_and_activity_timeout_require_their_own_pass() {
    let mut stack = stack(8).await;
    start(&stack, "work", 1000).await;
    let task = poll(&stack, "work").await;
    complete(
        &stack,
        task,
        vec![
            command::Command {
                command_type: CommandType::StartTimer as i32,
                attributes: Some(command::command::Attributes::StartTimerCommandAttributes(
                    command::StartTimerCommandAttributes {
                        timer_id: "timer".into(),
                        start_to_fire_timeout: Some(prost_types::Duration {
                            seconds: 4,
                            nanos: 0,
                        }),
                    },
                )),
                ..Default::default()
            },
            command::Command {
                command_type: CommandType::ScheduleActivityTask as i32,
                attributes: Some(
                    command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        command::ScheduleActivityTaskCommandAttributes {
                            activity_id: "activity".into(),
                            activity_type: Some(common::ActivityType {
                                name: "activity".into(),
                            }),
                            task_queue: Some(taskqueue::TaskQueue {
                                name: "activity".into(),
                                ..Default::default()
                            }),
                            schedule_to_close_timeout: Some(prost_types::Duration {
                                seconds: 5,
                                nanos: 0,
                            }),
                            start_to_close_timeout: Some(prost_types::Duration {
                                seconds: 2,
                                nanos: 0,
                            }),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            },
        ],
    )
    .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    let before = history(&stack, "work").await;
    assert_eq!(count(&before, EventType::TimerFired), 0);
    assert_eq!(count(&before, EventType::ActivityTaskTimedOut), 0);
    stack.passes.timers.run_once().await;
    let timer = history(&stack, "work").await;
    assert_eq!(count(&timer, EventType::TimerFired), 1);
    assert_eq!(count(&timer, EventType::ActivityTaskTimedOut), 0);
    stack.passes.activity_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "work").await,
            EventType::ActivityTaskTimedOut
        ),
        1
    );
    stack.passes.timers.run_once().await;
    stack.passes.activity_timeouts.run_once().await;
    let after = history(&stack, "work").await;
    assert_eq!(count(&after, EventType::TimerFired), 1);
    assert_eq!(count(&after, EventType::ActivityTaskTimedOut), 1);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn workflow_task_deadline_requires_its_pass() {
    let mut stack = stack(9).await;
    start(&stack, "held", 1000).await;
    let task = poll(&stack, "held").await;
    assert!(!task.task_token.is_empty());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        count(
            &history(&stack, "held").await,
            EventType::WorkflowTaskTimedOut
        ),
        0
    );
    stack.passes.workflow_task_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "held").await,
            EventType::WorkflowTaskTimedOut
        ),
        1
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn outbound_signal_is_owned_and_needs_explicit_admission() {
    let mut stack = stack(10).await;
    start(&stack, "source", 1000).await;
    start(&stack, "target", 1000).await;
    let task = poll(&stack, "source").await;
    complete(
        &stack,
        task,
        vec![command::Command {
            command_type: CommandType::SignalExternalWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    command::SignalExternalWorkflowExecutionCommandAttributes {
                        execution: Some(common::WorkflowExecution {
                            workflow_id: "target".into(),
                            run_id: String::new(),
                        }),
                        signal_name: "wake".into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
    )
    .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        count(
            &history(&stack, "target").await,
            EventType::WorkflowExecutionSignaled
        ),
        0
    );
    stack.passes.outbound.run_once().await;
    stack.passes.outbound.join_in_flight().await;
    assert_eq!(
        count(
            &history(&stack, "target").await,
            EventType::WorkflowExecutionSignaled
        ),
        1
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn independent_seeded_stacks_reproduce_run_ids_histories_and_task_tokens() {
    let first = stack(12).await;
    let second = stack(12).await;
    let different = stack(13).await;
    let a = start(&first, "same", 1000).await;
    let b = start(&second, "same", 1000).await;
    let c = start(&different, "same", 1000).await;
    assert_eq!(a, b);
    assert_ne!(a, c);
    let a = poll(&first, "same").await;
    let b = poll(&second, "same").await;
    assert_eq!(a.task_token, b.task_token);
    assert_eq!(
        a.history.unwrap().encode_to_vec(),
        b.history.unwrap().encode_to_vec()
    );
    first.tasks.cancel_and_join().await;
    assert!(second.tasks.observer().remaining_tasks() > 0);
    second.tasks.cancel_and_join().await;
    different.tasks.cancel_and_join().await;
    let a = build_manual_stack(Arc::new(TestClock::new()), Arc::new(RandomIdentities))
        .await
        .unwrap();
    let b = build_manual_stack(Arc::new(TestClock::new()), Arc::new(RandomIdentities))
        .await
        .unwrap();
    assert_ne!(
        start(&a, "random", 1000).await,
        start(&b, "random", 1000).await
    );
    a.tasks.cancel_and_join().await;
    b.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn dropping_stack_cancels_lanes_and_observer_joins_them() {
    let stack = stack(14).await;
    let observer = stack.tasks.observer();
    start(&stack, "drop", 1000).await;
    drop(stack);
    observer.join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn panic_in_owned_task_cancels_the_entire_stack() {
    let stack = stack(15).await;
    let observer = stack.tasks.observer();
    let panic = observer.spawn(async {
        panic!("owned failure");
    });
    assert!(panic.await.unwrap_err().is_panic());
    observer.join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn policy_refresh_publishes_only_when_its_pass_runs() {
    let repository = Arc::new(InMemoryStore::default());
    let writer = RepositoryBackedTaskQueueConfigStore::new(repository.clone());
    let reader = Arc::new(RepositoryBackedTaskQueueConfigStore::new(repository));
    writer.hydrate().await.unwrap();
    reader.hydrate().await.unwrap();
    let key = tokeira_runtime::task_queue_config::TaskQueueConfigKey {
        namespace_id: tokeira_types::NamespaceId(uuid::Uuid::from_u128(1)),
        task_queue: tokeira_types::TaskQueueName("policy".into()),
        kind: tokeira_runtime::task_queue_config::TaskQueueConfigKind::Activity,
    };
    let expected = writer
        .apply(
            key.clone(),
            tokeira_runtime::task_queue_config::TaskQueueConfigPatch {
                set_fairness_weight_overrides: BTreeMap::from([("tenant".into(), 2.0)]),
                ..Default::default()
            },
            1000,
        )
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(120)).await;
    assert_eq!(reader.get(&key).await.unwrap(), None);
    let mut pass = PolicyPass(reader.clone());
    pass.run_once().await;
    assert_eq!(reader.get(&key).await.unwrap(), Some(expected));
}

#[tokio::test(start_paused = true)]
async fn ordinary_builder_still_starts_timeout_and_projection_drivers() {
    let built = crate::build_in_memory_stack(
        crate::StackTransport::Embedded,
        Arc::new(crate::TokeiraConfig::default()),
        InMemoryStore::default(),
        false,
        crate::ChasmExtensions::default(),
        None,
        Arc::new(TestClock::new()),
    )
    .await
    .unwrap();
    let crate::ConstructedStack::Embedded(stack) = built else {
        panic!("embedded transport");
    };
    assert!(stack.manual.is_none());
    assert!(stack.runtime_tasks.remaining_tasks() > 0);
    assert!(stack.engine_tasks.remaining_tasks() > 0);
    let request = |rpc: &str, proto: Vec<u8>| tokeira_edge::InProcessGrpcRequest {
        service: "temporal.api.workflowservice.v1.WorkflowService".into(),
        rpc: rpc.into(),
        headers: Default::default(),
        proto: proto.into(),
    };
    stack
        .service
        .call(request(
            "StartWorkflowExecution",
            api::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "automatic".into(),
                request_id: "automatic".into(),
                workflow_type: Some(common::WorkflowType {
                    name: "automatic".into(),
                }),
                task_queue: Some(taskqueue::TaskQueue {
                    name: "automatic".into(),
                    ..Default::default()
                }),
                workflow_execution_timeout: Some(prost_types::Duration {
                    seconds: 2,
                    nanos: 0,
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut expired = false;
    for _ in 0..100 {
        let reply = stack
            .service
            .call(request(
                "GetWorkflowExecutionHistory",
                api::GetWorkflowExecutionHistoryRequest {
                    namespace: "default".into(),
                    execution: Some(common::WorkflowExecution {
                        workflow_id: "automatic".into(),
                        run_id: String::new(),
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        let history = api::GetWorkflowExecutionHistoryResponse::decode(reply.proto.as_slice())
            .unwrap()
            .history
            .unwrap();
        if count(&history.events, EventType::WorkflowExecutionTimedOut) == 1 {
            expired = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        expired,
        "production timeout driver made progress without a pass call"
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    let mut projected = false;
    for _ in 0..100 {
        let reply = stack
            .service
            .call(request(
                "ListWorkflowExecutions",
                api::ListWorkflowExecutionsRequest {
                    namespace: "default".into(),
                    page_size: 10,
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        if !api::ListWorkflowExecutionsResponse::decode(reply.proto.as_slice())
            .unwrap()
            .executions
            .is_empty()
        {
            projected = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        projected,
        "production projector made progress without a pass call"
    );
    stack.engine_tasks.begin_shutdown();
    stack.runtime_tasks.begin_shutdown();
    stack.engine_tasks.join().await;
    stack.runtime_tasks.join().await;
}
