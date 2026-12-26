//! Start admission through a whole engine (`load-driven-admission`): which
//! calls consult the start limit, the overloaded refusal at the wire, and an
//! SDK client's retry of it.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use prost::Message as _;
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, UntypedWorkflow, WorkflowStartOptions,
};
use tokeira_observability::LatencyHistogram;
use tokeira_proto::{
    common,
    enums::{CommandType, WorkflowIdConflictPolicy},
    public::temporal::api::{
        command::v1 as command, failure::v1 as failure, schedule::v1 as schedule,
        update::v1 as update, workflow::v1 as workflow,
    },
    taskqueue,
    workflowservice::{
        self as api,
        execute_multi_operation_request::{Operation, operation},
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::{
    RuntimeConfig, StartLimit,
    admission::{ACTIVATION_WAIT, Decision, SignalReading, StartCall},
    metrics::ADMISSION_SIGNAL_VALUE,
    test_clock::TestClock,
};
use tokeira_storage::InMemoryStore;
use tokeira_types::SeededIdentities;
use tokio::task::JoinSet;
use tonic::{Code, Request};

use crate::{
    ChasmExtensions, Engine, InProcessGrpcRequest, StartAdmission, TemporalEndpoint, TokeiraConfig,
    build_embedded,
    manual::{ManualOptions, ManualStack, build_manual_stack_with_options},
};

const NAMESPACE: &str = "default";
const WORKFLOW_SERVICE: &str = "temporal.api.workflowservice.v1.WorkflowService";
const REFUSAL: &str = "The server is at capacity; retry the start after a backoff.";

/// Readings with one signal over its target: a tick that sees them is
/// overloaded.
fn overloaded() -> [SignalReading; 1] {
    [SignalReading {
        signal: ACTIVATION_WAIT.name,
        value: Some(1.0),
        target: Some(0.5),
    }]
}

fn duration(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn queue(name: &str) -> Option<taskqueue::TaskQueue> {
    Some(taskqueue::TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

fn execution(workflow_id: &str) -> Option<common::WorkflowExecution> {
    Some(common::WorkflowExecution {
        workflow_id: workflow_id.to_owned(),
        run_id: String::new(),
    })
}

fn start_request(workflow_id: &str, request_id: &str) -> api::StartWorkflowExecutionRequest {
    api::StartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: workflow_id.into(),
        request_id: request_id.into(),
        workflow_type: Some(common::WorkflowType {
            name: "admission".into(),
        }),
        task_queue: queue(workflow_id),
        workflow_task_timeout: duration(10),
        ..Default::default()
    }
}

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one:
/// the edge refuses a task poll without a deadline.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(Duration::from_secs(70));
    request
}

fn code<T>(result: Result<tonic::Response<T>, tonic::Status>) -> Result<(), Code> {
    result.map(drop).map_err(|status| status.code())
}

// ── Property 10 ─────────────────────────────────────────────────────────────

/// A call from the *Calls* table, or an engine-own start. Each call in a
/// sequence works on its own workflow, activity or schedule ids, so a refused
/// start never changes what a later call finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    // A client's start that creates a run or an execution.
    StartWorkflow,
    SignalWithStart,
    UpdateWithStart,
    StartActivity,
    // A client's start that returns or reaches what is already there.
    StartWorkflowAgain,
    StartWorkflowUseExisting,
    SignalWithStartRunning,
    StartActivityAgain,
    // Traffic of admitted runs, and operator actions.
    Signal,
    Describe,
    RequestCancel,
    Terminate,
    Reset,
    CreateSchedule,
    // The engine's own starts.
    Child,
    ContinueAsNew,
    Retry,
    Cron,
}

impl Call {
    const ALL: [Call; 18] = [
        Call::StartWorkflow,
        Call::SignalWithStart,
        Call::UpdateWithStart,
        Call::StartActivity,
        Call::StartWorkflowAgain,
        Call::StartWorkflowUseExisting,
        Call::SignalWithStartRunning,
        Call::StartActivityAgain,
        Call::Signal,
        Call::Describe,
        Call::RequestCancel,
        Call::Terminate,
        Call::Reset,
        Call::CreateSchedule,
        Call::Child,
        Call::ContinueAsNew,
        Call::Retry,
        Call::Cron,
    ];

    /// The four client starts that create a run: the only calls the limit
    /// may refuse.
    fn creates_a_run(self) -> bool {
        matches!(
            self,
            Call::StartWorkflow
                | Call::SignalWithStart
                | Call::UpdateWithStart
                | Call::StartActivity
        )
    }
}

/// Two manual stacks that differ only in their start admission: `limited`
/// refuses every start that consults its limit, `off` has no limit.
struct Pair {
    limited: ManualStack,
    off: ManualStack,
}

async fn manual_stack(seed: u64, start_admission: StartAdmission) -> ManualStack {
    build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(seed)),
        ManualOptions {
            standalone_activities: true,
            start_admission,
            ..ManualOptions::default()
        },
    )
    .await
    .expect("manual stack")
}

fn run_id(response: &api::DescribeWorkflowExecutionResponse) -> String {
    response
        .workflow_execution_info
        .as_ref()
        .and_then(|info| info.execution.as_ref())
        .map(|execution| execution.run_id.clone())
        .expect("a described workflow names its run")
}

async fn describe(
    stack: &ManualStack,
    workflow_id: &str,
) -> Result<api::DescribeWorkflowExecutionResponse, Code> {
    stack
        .workflow
        .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            execution: execution(workflow_id),
        }))
        .await
        .map(tonic::Response::into_inner)
        .map_err(|status| status.code())
}

async fn start(stack: &ManualStack, request: api::StartWorkflowExecutionRequest) {
    stack
        .workflow
        .start_workflow_execution(Request::new(request))
        .await
        .expect("seed workflow starts");
}

async fn poll(stack: &ManualStack, task_queue: &str) -> api::PollWorkflowTaskQueueResponse {
    let task = stack
        .workflow
        .poll_workflow_task_queue(worker_poll(api::PollWorkflowTaskQueueRequest {
            namespace: NAMESPACE.into(),
            identity: "worker".into(),
            task_queue: queue(task_queue),
            ..Default::default()
        }))
        .await
        .expect("poll workflow task")
        .into_inner();
    assert!(
        !task.task_token.is_empty(),
        "a workflow task is ready on {task_queue}"
    );
    task
}

async fn complete(
    stack: &ManualStack,
    task: api::PollWorkflowTaskQueueResponse,
    commands: Vec<command::Command>,
) {
    stack
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: NAMESPACE.into(),
            identity: "worker".into(),
            task_token: task.task_token,
            commands,
            ..Default::default()
        }))
        .await
        .expect("complete workflow task");
}

fn activity_request(activity_id: &str, request_id: &str) -> api::StartActivityExecutionRequest {
    api::StartActivityExecutionRequest {
        namespace: NAMESPACE.into(),
        activity_id: activity_id.into(),
        request_id: request_id.into(),
        activity_type: Some(common::ActivityType {
            name: "admission".into(),
        }),
        task_queue: queue(activity_id),
        start_to_close_timeout: duration(10),
        ..Default::default()
    }
}

/// Create what call `index` works on, before the limit is driven: a running
/// workflow, a workflow with a completed task to reset to, a retrying or cron
/// workflow, or a started activity.
async fn seed(stack: &ManualStack, call: Call, index: usize) {
    let id = format!("w{index}");
    let request_id = format!("seed-{index}");
    match call {
        Call::StartWorkflowAgain
        | Call::StartWorkflowUseExisting
        | Call::SignalWithStartRunning
        | Call::Signal
        | Call::Describe
        | Call::RequestCancel
        | Call::Terminate
        | Call::Child
        | Call::ContinueAsNew => start(stack, start_request(&id, &request_id)).await,
        Call::Reset => {
            start(stack, start_request(&id, &request_id)).await;
            let task = poll(stack, &id).await;
            complete(stack, task, Vec::new()).await;
        }
        Call::Retry => {
            start(
                stack,
                api::StartWorkflowExecutionRequest {
                    retry_policy: Some(common::RetryPolicy {
                        initial_interval: duration(1),
                        backoff_coefficient: 2.0,
                        maximum_attempts: 3,
                        ..Default::default()
                    }),
                    ..start_request(&id, &request_id)
                },
            )
            .await;
        }
        Call::Cron => {
            start(
                stack,
                api::StartWorkflowExecutionRequest {
                    cron_schedule: "* * * * *".into(),
                    ..start_request(&id, &request_id)
                },
            )
            .await;
        }
        Call::StartActivityAgain => {
            stack
                .workflow
                .start_activity_execution(Request::new(activity_request(
                    &format!("a{index}"),
                    &request_id,
                )))
                .await
                .expect("seed activity starts");
        }
        Call::StartWorkflow
        | Call::SignalWithStart
        | Call::UpdateWithStart
        | Call::StartActivity
        | Call::CreateSchedule => {}
    }
}

fn command(
    command_type: CommandType,
    attributes: command::command::Attributes,
) -> command::Command {
    command::Command {
        command_type: command_type as i32,
        attributes: Some(attributes),
        ..Default::default()
    }
}

/// Complete `id`'s next workflow task with `commands`, and answer whether the
/// workflow's current run is then a new one.
async fn replaced_by_a_new_run(
    stack: &ManualStack,
    id: &str,
    commands: Vec<command::Command>,
) -> Result<(), Code> {
    let before = run_id(&describe(stack, id).await?);
    let task = poll(stack, id).await;
    complete(stack, task, commands).await;
    let after = run_id(&describe(stack, id).await?);
    if after == before {
        Err(Code::FailedPrecondition)
    } else {
        Ok(())
    }
}

async fn run(stack: &mut ManualStack, call: Call, index: usize) -> Result<(), Code> {
    let id = format!("w{index}");
    let new_id = format!("new{index}");
    let seed_request = format!("seed-{index}");
    let workflow = &stack.workflow;
    match call {
        Call::StartWorkflow => code(
            workflow
                .start_workflow_execution(Request::new(start_request(&new_id, &new_id)))
                .await,
        ),
        Call::SignalWithStart => code(
            workflow
                .signal_with_start_workflow_execution(Request::new(
                    api::SignalWithStartWorkflowExecutionRequest {
                        namespace: NAMESPACE.into(),
                        workflow_id: new_id.clone(),
                        request_id: new_id.clone(),
                        workflow_type: Some(common::WorkflowType {
                            name: "admission".into(),
                        }),
                        task_queue: queue(&new_id),
                        signal_name: "wake".into(),
                        ..Default::default()
                    },
                ))
                .await,
        ),
        Call::UpdateWithStart => code(
            workflow
                .execute_multi_operation(Request::new(api::ExecuteMultiOperationRequest {
                    namespace: NAMESPACE.into(),
                    operations: vec![
                        Operation {
                            operation: Some(operation::Operation::StartWorkflow(start_request(
                                &new_id, &new_id,
                            ))),
                        },
                        Operation {
                            operation: Some(operation::Operation::UpdateWorkflow(
                                api::UpdateWorkflowExecutionRequest {
                                    namespace: NAMESPACE.into(),
                                    workflow_execution: execution(&new_id),
                                    request: Some(update::Request {
                                        meta: Some(update::Meta {
                                            update_id: new_id.clone(),
                                            identity: "client".into(),
                                        }),
                                        input: Some(update::Input {
                                            name: "update".into(),
                                            ..Default::default()
                                        }),
                                    }),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                }))
                .await,
        ),
        Call::StartActivity => code(
            workflow
                .start_activity_execution(Request::new(activity_request(
                    &format!("a-new{index}"),
                    &new_id,
                )))
                .await,
        ),
        Call::StartWorkflowAgain => code(
            workflow
                .start_workflow_execution(Request::new(start_request(&id, &seed_request)))
                .await,
        ),
        Call::StartWorkflowUseExisting => code(
            workflow
                .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
                    workflow_id_conflict_policy: WorkflowIdConflictPolicy::UseExisting as i32,
                    ..start_request(&id, &format!("again-{index}"))
                }))
                .await,
        ),
        Call::SignalWithStartRunning => code(
            workflow
                .signal_with_start_workflow_execution(Request::new(
                    api::SignalWithStartWorkflowExecutionRequest {
                        namespace: NAMESPACE.into(),
                        workflow_id: id.clone(),
                        request_id: format!("again-{index}"),
                        workflow_type: Some(common::WorkflowType {
                            name: "admission".into(),
                        }),
                        task_queue: queue(&id),
                        signal_name: "wake".into(),
                        ..Default::default()
                    },
                ))
                .await,
        ),
        Call::StartActivityAgain => code(
            workflow
                .start_activity_execution(Request::new(activity_request(
                    &format!("a{index}"),
                    &seed_request,
                )))
                .await,
        ),
        Call::Signal => code(
            workflow
                .signal_workflow_execution(Request::new(api::SignalWorkflowExecutionRequest {
                    namespace: NAMESPACE.into(),
                    workflow_execution: execution(&id),
                    signal_name: "wake".into(),
                    request_id: format!("signal-{index}"),
                    ..Default::default()
                }))
                .await,
        ),
        Call::Describe => describe(stack, &id).await.map(drop),
        Call::RequestCancel => code(
            workflow
                .request_cancel_workflow_execution(Request::new(
                    api::RequestCancelWorkflowExecutionRequest {
                        namespace: NAMESPACE.into(),
                        workflow_execution: execution(&id),
                        request_id: format!("cancel-{index}"),
                        ..Default::default()
                    },
                ))
                .await,
        ),
        Call::Terminate => code(
            workflow
                .terminate_workflow_execution(Request::new(
                    api::TerminateWorkflowExecutionRequest {
                        namespace: NAMESPACE.into(),
                        workflow_execution: execution(&id),
                        reason: "admission".into(),
                        ..Default::default()
                    },
                ))
                .await,
        ),
        Call::Reset => {
            let before = run_id(&describe(stack, &id).await?);
            code(
                workflow
                    .reset_workflow_execution(Request::new(api::ResetWorkflowExecutionRequest {
                        namespace: NAMESPACE.into(),
                        workflow_execution: execution(&id),
                        reason: "admission".into(),
                        workflow_task_finish_event_id: 4,
                        request_id: format!("reset-{index}"),
                        ..Default::default()
                    }))
                    .await,
            )?;
            if run_id(&describe(stack, &id).await?) == before {
                return Err(Code::FailedPrecondition);
            }
            Ok(())
        }
        Call::CreateSchedule => code(
            workflow
                .create_schedule(Request::new(api::CreateScheduleRequest {
                    namespace: NAMESPACE.into(),
                    schedule_id: format!("s{index}"),
                    request_id: format!("schedule-{index}"),
                    schedule: Some(schedule::Schedule {
                        spec: Some(schedule::ScheduleSpec {
                            interval: vec![schedule::IntervalSpec {
                                interval: duration(3600),
                                phase: None,
                            }],
                            ..Default::default()
                        }),
                        action: Some(schedule::ScheduleAction {
                            action: Some(schedule::schedule_action::Action::StartWorkflow(
                                workflow::NewWorkflowExecutionInfo {
                                    workflow_id: format!("scheduled{index}"),
                                    workflow_type: Some(common::WorkflowType {
                                        name: "admission".into(),
                                    }),
                                    task_queue: queue(&format!("scheduled{index}")),
                                    ..Default::default()
                                },
                            )),
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
                .await,
        ),
        Call::Child => {
            let child = format!("child{index}");
            let task = poll(stack, &id).await;
            complete(
                stack,
                task,
                vec![command(
                    CommandType::StartChildWorkflowExecution,
                    command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                        command::StartChildWorkflowExecutionCommandAttributes {
                            workflow_id: child.clone(),
                            workflow_type: Some(common::WorkflowType {
                                name: "child".into(),
                            }),
                            task_queue: queue(&child),
                            ..Default::default()
                        },
                    ),
                )],
            )
            .await;
            // The publisher starts the child after the parent's commit; the
            // outbound pass retries it if that first attempt is lost.
            for _ in 0..50 {
                if describe(stack, &child).await.is_ok() {
                    return Ok(());
                }
                stack.passes.outbound.run_once().await;
                stack.passes.outbound.join_in_flight().await;
                tokio::task::yield_now().await;
            }
            Err(Code::NotFound)
        }
        Call::ContinueAsNew => {
            replaced_by_a_new_run(
                stack,
                &id,
                vec![command(
                    CommandType::ContinueAsNewWorkflowExecution,
                    command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                        command::ContinueAsNewWorkflowExecutionCommandAttributes {
                            workflow_type: Some(common::WorkflowType {
                                name: "admission".into(),
                            }),
                            task_queue: queue(&id),
                            workflow_task_timeout: duration(10),
                            ..Default::default()
                        },
                    ),
                )],
            )
            .await
        }
        Call::Retry => {
            replaced_by_a_new_run(
                stack,
                &id,
                vec![command(
                    CommandType::FailWorkflowExecution,
                    command::command::Attributes::FailWorkflowExecutionCommandAttributes(
                        command::FailWorkflowExecutionCommandAttributes {
                            failure: Some(failure::Failure {
                                message: "retry me".into(),
                                ..Default::default()
                            }),
                        },
                    ),
                )],
            )
            .await
        }
        Call::Cron => {
            replaced_by_a_new_run(
                stack,
                &id,
                vec![command(
                    CommandType::CompleteWorkflowExecution,
                    command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        command::CompleteWorkflowExecutionCommandAttributes { result: None },
                    ),
                )],
            )
            .await
        }
    }
}

async fn nothing_but_a_client_new_run_start_consults_the_limit(seed_value: u64, calls: Vec<Call>) {
    let mut pair = Pair {
        limited: manual_stack(seed_value, StartAdmission::On).await,
        off: manual_stack(seed_value, StartAdmission::Off).await,
    };
    assert!(pair.off.start_limit.is_none(), "mode off builds no limit");
    for (index, call) in calls.iter().copied().enumerate() {
        if call == Call::Cron {
            seed(&pair.limited, call, index).await;
            seed(&pair.off, call, index).await;
        }
    }
    // A cron workflow's first run waits for the next whole minute. Its delay
    // elapses here, before any other workflow exists, so no later step moves
    // the clock while a workflow task waits for its poll.
    if calls.contains(&Call::Cron) {
        tokio::time::advance(Duration::from_secs(61)).await;
        pair.limited.passes.timers.run_once().await;
        pair.off.passes.timers.run_once().await;
    }
    for (index, call) in calls.iter().copied().enumerate() {
        if call != Call::Cron {
            seed(&pair.limited, call, index).await;
            seed(&pair.off, call, index).await;
        }
    }
    let limit: Arc<StartLimit> = pair
        .limited
        .start_limit
        .clone()
        .expect("mode on builds a limit");
    limit.refuse_every_start_for_test();

    for (index, call) in calls.iter().copied().enumerate() {
        let before = limit.counts_since_tick_for_test();
        let limited = run(&mut pair.limited, call, index).await;
        let after = limit.counts_since_tick_for_test();
        if call.creates_a_run() {
            assert_eq!(limited, Err(Code::ResourceExhausted), "{call:?} is refused");
            assert_eq!(
                after,
                (before.0, before.1 + 1),
                "{call:?} consults the limit once"
            );
            if call != Call::StartActivity {
                assert_eq!(
                    describe(&pair.limited, &format!("new{index}"))
                        .await
                        .map(drop),
                    Err(Code::NotFound),
                    "a refused {call:?} creates no run"
                );
            }
        } else {
            assert_eq!(after, before, "{call:?} does not consult the limit");
            assert_eq!(limited, Ok(()), "{call:?} succeeds under the limit");
            let off = run(&mut pair.off, call, index).await;
            assert_eq!(limited, off, "{call:?} answers as with admission off");
        }
    }
    pair.limited.tasks.cancel_and_join().await;
    pair.off.tasks.cancel_and_join().await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: load-driven-admission, Property 10: Nothing but a client's new-run start consults the limit
    //
    // The scheduled start is the one engine-own start not driven here: a
    // manual stack runs no schedule engine. Its runs start through the
    // runtime's `start_workflow_with_policy`, which never consults the limit.
    #[test]
    fn nothing_but_a_client_new_run_start_consults_the_limit_property(
        seed_value in any::<u64>(),
        calls in prop::collection::vec(prop::sample::select(Call::ALL.to_vec()), 1..=6),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("test runtime")
            .block_on(nothing_but_a_client_new_run_start_consults_the_limit(seed_value, calls));
    }
}

// ── Engine integration ──────────────────────────────────────────────────────

async fn try_start(
    endpoint: &TemporalEndpoint,
    workflow_id: &str,
) -> Result<api::StartWorkflowExecutionResponse, tonic::Status> {
    let response = endpoint
        .call(InProcessGrpcRequest {
            service: WORKFLOW_SERVICE.to_owned(),
            rpc: "StartWorkflowExecution".to_owned(),
            headers: Default::default(),
            proto: start_request(workflow_id, workflow_id)
                .encode_to_vec()
                .into(),
        })
        .await?;
    api::StartWorkflowExecutionResponse::decode(response.proto.as_slice())
        .map_err(|error| tonic::Status::internal(error.to_string()))
}

async fn describe_code(endpoint: &TemporalEndpoint, workflow_id: &str) -> Result<(), Code> {
    endpoint
        .call(InProcessGrpcRequest {
            service: WORKFLOW_SERVICE.to_owned(),
            rpc: "DescribeWorkflowExecution".to_owned(),
            headers: Default::default(),
            proto: api::DescribeWorkflowExecutionRequest {
                namespace: NAMESPACE.into(),
                execution: execution(workflow_id),
            }
            .encode_to_vec()
            .into(),
        })
        .await
        .map(drop)
        .map_err(|status| status.code())
}

/// Set `limit` as an overload that lasts sets it, to its lowest, ten starts a
/// second, with `places` of its burst left. It earns the next one in a second
/// from now, so a test has that long to meet an empty bucket.
fn leave_places(limit: &StartLimit, places: usize) {
    const BURST: usize = 10;
    let call = StartCall::StartWorkflowExecution;
    let soon = limit.now() + Duration::from_secs(1);
    // The engine's own ticks may have seen a slow moment already, so the limit
    // may take fewer than five ticks to set.
    let set = (0..5).any(|_| {
        for _ in 0..BURST {
            limit.admit_at(soon, call).expect("an open limit admits");
        }
        limit.tick_at(soon, &overloaded()) == Decision::Set
    });
    assert!(set, "five overloaded ticks in a row set the limit");
    assert_eq!(limit.limit(), Some(10.0));
    for _ in places..BURST {
        limit.admit_at(soon, call).expect("a set limit's burst");
    }
}

/// The engine's own background work is handed this same limit. With none, it
/// has nothing to slow down for.
#[tokio::test]
async fn mode_off_builds_no_limit() {
    let mut config = TokeiraConfig::default();
    config.emergency.start_admission = StartAdmission::Off;
    let engine = Engine::start_with_config(config)
        .await
        .expect("engine starts");
    assert!(engine.start_limit().is_none());
    engine.shutdown().await.expect("engine shuts down");
}

#[tokio::test]
async fn a_start_past_a_set_limit_is_refused_and_adds_no_run() {
    let engine = Engine::start_with_config(TokeiraConfig::default())
        .await
        .expect("engine starts");
    let limit = engine
        .start_limit()
        .expect("mode on, the default, builds a limit");
    assert!(limit.refuses());
    leave_places(limit, 1);
    let endpoint = engine.endpoint();

    try_start(&endpoint, "first")
        .await
        .expect("the last place admits the first start");
    let refusal = try_start(&endpoint, "second")
        .await
        .expect_err("the second start finds the bucket empty");
    assert_eq!(refusal.code(), Code::ResourceExhausted);
    assert_eq!(refusal.message(), REFUSAL);
    assert_eq!(describe_code(&endpoint, "first").await, Ok(()));
    assert_eq!(
        describe_code(&endpoint, "second").await,
        Err(Code::NotFound),
        "a refused start adds no run"
    );
    engine.shutdown().await.expect("engine shuts down");
}

fn signal_gauge(recorder: &DebuggingRecorder, name: &str, signal: &str) -> f64 {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let key = key.key();
            let labelled = key.labels().any(|label| label.value() == signal);
            match value {
                DebugValue::Gauge(value) if key.name() == name && labelled => {
                    Some(value.into_inner())
                }
                _ => None,
            }
        })
        .unwrap_or_else(|| panic!("no gauge {name} for {signal}"))
}

/// A database that stops answering holds every slot, and the runs behind them
/// wait. The engine must take that wait as load.
#[test]
fn an_engine_with_every_slot_taken_is_overloaded() {
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("test runtime")
            .block_on(starve_every_slot_of_an_engine(&recorder));
    });
}

async fn starve_every_slot_of_an_engine(recorder: &DebuggingRecorder) {
    let store = InMemoryStore::default();
    let stack = build_embedded(
        Arc::new(TokeiraConfig::default()),
        store.clone(),
        false,
        ChasmExtensions::default(),
    )
    .await
    .expect("engine starts");
    let endpoint = TemporalEndpoint {
        service: stack.service.clone(),
        shutdown: stack.background_cancel.clone(),
    };
    let limit = stack.start_limit.clone().expect("mode on builds a limit");
    assert!(!limit.is_overloaded());

    // The in-memory store names no number of commits, so the engine has one
    // slot for each lane.
    let runs = RuntimeConfig::default().lane_count + 2;
    store.stall_commits();
    let mut starts = JoinSet::new();
    for run in 0..runs {
        let endpoint = endpoint.clone();
        starts.spawn(async move { try_start(&endpoint, &format!("held-{run}")).await });
    }
    // The clock moves only when every task waits, so this takes no time. Seven
    // seconds hold the five overloaded ticks in a row, the first of them a
    // second after the starts at the earliest.
    tokio::time::sleep(Duration::from_secs(7)).await;

    let waited = signal_gauge(recorder, ADMISSION_SIGNAL_VALUE, ACTIVATION_WAIT.name);
    let highest_target = LatencyHistogram::bucket_end(ACTIVATION_WAIT.ceiling).as_secs_f64();
    assert!(waited > highest_target, "{waited} > {highest_target}");
    assert!(limit.is_overloaded());

    store.resume_commits();
    while let Some(started) = starts.join_next().await {
        started
            .expect("a start's task")
            .expect("a held start goes on");
    }
    stack.background_cancel.cancel();
    stack.engine_tasks.begin_shutdown();
    stack.runtime_tasks.begin_shutdown();
    stack.engine_tasks.join().await;
    stack.runtime_tasks.join().await;
}

fn starts_refused(recorder: &DebuggingRecorder) -> BTreeMap<String, u64> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == tokeira_runtime::metrics::ADMISSION_STARTS_REFUSED_TOTAL
        })
        .map(|(key, _, _, value)| {
            let call = key
                .key()
                .labels()
                .find(|label| label.key() == "call")
                .map(|label| label.value().to_owned())
                .expect("call label");
            let DebugValue::Counter(count) = value else {
                panic!("starts refused is a counter");
            };
            (call, count)
        })
        .collect()
}

/// The Temporal SDK client retries a RESOURCE_EXHAUSTED start after its
/// throttle backoff of at least a second, by which time the bucket has a
/// token again.
#[test]
fn an_sdk_client_retries_the_refusal_and_starts_the_workflow() {
    let recorder = DebuggingRecorder::new();
    // A current-thread runtime runs every engine task on this thread, so the
    // thread's recorder sees the refusal the edge records.
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(async {
                let engine = Engine::start_with_config(TokeiraConfig::default())
                    .await
                    .expect("engine starts");
                let limit = engine.start_limit().expect("mode on builds a limit");
                let endpoint = engine.endpoint();
                let connection = Connection::connect(
                    ConnectionOptions::new(
                        url::Url::parse("http://tokeira-engine.invalid:7233").expect("url"),
                    )
                    .service_override(engine.service_override())
                    .dns_load_balancing(None)
                    .build(),
                )
                .await
                .expect("the SDK connects");
                let client = Client::new(connection, ClientOptions::new(NAMESPACE).build())
                    .expect("SDK client");
                leave_places(limit, 0);
                client
                    .start_workflow(
                        UntypedWorkflow::new("admission"),
                        Default::default(),
                        WorkflowStartOptions::new("sdk", "sdk").build(),
                    )
                    .await
                    .expect("the SDK retries until the start is admitted");
                assert_eq!(describe_code(&endpoint, "sdk").await, Ok(()));
                engine.shutdown().await.expect("engine shuts down");
            });
    });
    assert!(
        starts_refused(&recorder)
            .get(StartCall::StartWorkflowExecution.as_str())
            .is_some_and(|refused| *refused >= 1),
        "the SDK's first attempt met an empty bucket"
    );
}
