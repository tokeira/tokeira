//! Version cutovers and ramps while workers of either kind already wait, driven
//! through the public poll, start and deployment calls.

use std::collections::BTreeSet;

use super::*;
use prost::Message as _;
use tokeira_proto::{
    public::temporal::api::{
        command::v1 as command, protocol::v1 as protocol, update::v1 as update,
    },
    workflowservice::{
        PollWorkflowTaskQueueResponse,
        execute_multi_operation_request::{Operation, operation},
        execute_multi_operation_response::response,
    },
};
use tokeira_types::{BuildId as WorkerBuildId, DeploymentId, QueueKey, TaskKind, TaskQueueName};
use tokio::task::JoinHandle;

const DEPLOYMENT: &str = "orders";
const QUEUE: &str = "start-routing";
/// A task queue that no deployment serves. The activities that its runs schedule
/// on [`QUEUE`] are independent: they follow that queue's routing alone.
const UNVERSIONED: &str = "unversioned";

struct Fixture {
    grpc: WorkflowServiceGrpc,
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
}

fn activities_of(build: Option<&str>) -> QueueKey {
    QueueKey {
        task_kind: TaskKind::Activity,
        ..queue_of(build)
    }
}

fn queue_of(build: Option<&str>) -> QueueKey {
    QueueKey {
        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName(QUEUE.into()),
        task_kind: TaskKind::Workflow,
        deployment: build.map(|_| DeploymentId(DEPLOYMENT.into())),
        build_id: build.map(|build| WorkerBuildId(build.into())),
    }
}

fn queue(name: &str) -> tokeira_proto::taskqueue::TaskQueue {
    tokeira_proto::taskqueue::TaskQueue {
        name: name.into(),
        ..Default::default()
    }
}

fn within<T>(message: T, timeout: &str) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("grpc-timeout", timeout.parse().expect("ASCII timeout"));
    request
}

fn poll_request(build: Option<&str>, timeout: &str) -> Request<PollWorkflowTaskQueueRequest> {
    let message = PollWorkflowTaskQueueRequest {
        namespace: "default".into(),
        task_queue: Some(queue(QUEUE)),
        identity: "worker".into(),
        deployment_options: build.map(|build| worker_deployment_options(DEPLOYMENT, build)),
        ..Default::default()
    };
    within(message, timeout)
}

fn activity_poll_request(
    build: Option<&str>,
    timeout: &str,
) -> Request<workflowservice::PollActivityTaskQueueRequest> {
    let message = workflowservice::PollActivityTaskQueueRequest {
        namespace: "default".into(),
        task_queue: Some(queue(QUEUE)),
        identity: "worker".into(),
        deployment_options: build.map(|build| worker_deployment_options(DEPLOYMENT, build)),
        ..Default::default()
    };
    within(message, timeout)
}

impl Fixture {
    /// Blue and green have both polled the queue, as workers of an earlier
    /// rollout step would have.
    async fn new() -> Self {
        let store = Arc::new(InMemoryStore::default());
        let runtime = build_runtime(store.clone(), store.clone());
        let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
        for build in ["blue", "green"] {
            for task_queue_type in [
                DeploymentTaskQueueType::Workflow,
                DeploymentTaskQueueType::Activity,
            ] {
                registry
                    .register_polled_deployment(RegisterPolledDeployment {
                        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                        deployment_name: DeploymentName(DEPLOYMENT.into()),
                        build_id: BuildId(build.into()),
                        task_queue: QUEUE.into(),
                        task_queue_type,
                        identity: "worker".into(),
                    })
                    .await
                    .unwrap();
            }
        }
        let grpc = WorkflowServiceGrpc::new(
            build_service_on_runtime(
                runtime.clone(),
                store,
                vec![ResolvedNamespace::default()],
                Arc::new(EmptyVisibilityApi),
                |runtime| runtime,
            )
            .await,
        );
        Self { grpc, runtime }
    }

    async fn park(&self, build: Option<&str>) -> JoinHandle<PollWorkflowTaskQueueResponse> {
        let (grpc, request) = (self.grpc.clone(), poll_request(build, "70S"));
        let poll = tokio::spawn(async move {
            grpc.poll_workflow_task_queue(request)
                .await
                .expect("a waiting poll")
                .into_inner()
        });
        while !self
            .runtime
            .broker()
            .queues_with_waiters()
            .await
            .contains(&queue_of(build))
        {
            tokio::task::yield_now().await;
        }
        poll
    }

    /// The workflow whose task `build` receives before its poll ends.
    async fn poll(&self, build: Option<&str>) -> Option<String> {
        self.grpc
            .poll_workflow_task_queue(poll_request(build, "5S"))
            .await
            .expect("poll")
            .into_inner()
            .workflow_execution
            .map(|execution| execution.workflow_id)
    }

    async fn park_activity(
        &self,
        build: Option<&str>,
    ) -> JoinHandle<workflowservice::PollActivityTaskQueueResponse> {
        let (grpc, request) = (self.grpc.clone(), activity_poll_request(build, "70S"));
        let poll = tokio::spawn(async move {
            grpc.poll_activity_task_queue(request)
                .await
                .expect("a waiting poll")
                .into_inner()
        });
        let broker = self.runtime.activity_broker();
        while !broker
            .queues_with_waiters()
            .await
            .contains(&activities_of(build))
        {
            tokio::task::yield_now().await;
        }
        poll
    }

    async fn waiting_activities(&self, build: Option<&str>) -> usize {
        let broker = self.runtime.activity_broker();
        broker.backlog_stats(&activities_of(build)).await.count
    }

    /// The workflows whose activities `build` receives until a poll ends empty.
    async fn poll_all_activities(&self, build: Option<&str>) -> BTreeSet<String> {
        let mut taken = BTreeSet::new();
        loop {
            let task = self
                .grpc
                .poll_activity_task_queue(activity_poll_request(build, "5S"))
                .await
                .expect("poll")
                .into_inner();
            let Some(execution) = task.workflow_execution else {
                return taken;
            };
            taken.insert(execution.workflow_id);
        }
    }

    async fn poll_all(&self, build: Option<&str>) -> BTreeSet<String> {
        let mut taken = BTreeSet::new();
        while let Some(workflow) = self.poll(build).await {
            taken.insert(workflow);
        }
        taken
    }

    /// Start `workflow` on `on` and have an unversioned worker schedule one
    /// activity on [`QUEUE`].
    async fn start_with_activity(&self, workflow: &str, on: &str) {
        self.start_with_activity_on(workflow, on, QUEUE).await;
    }

    async fn start_with_activity_on(&self, workflow: &str, on: &str, activities: &str) {
        self.start_on(workflow, on).await;
        let mut request = poll_request(None, "5S");
        request.get_mut().task_queue = Some(queue(on));
        let task = self
            .grpc
            .poll_workflow_task_queue(request)
            .await
            .expect("poll")
            .into_inner();
        self.grpc
            .respond_workflow_task_completed(Request::new(
                workflowservice::RespondWorkflowTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: task.task_token,
                    identity: "worker".into(),
                    commands: vec![command::Command {
                        command_type: enums::CommandType::ScheduleActivityTask as i32,
                        attributes: Some(
                            command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                                command::ScheduleActivityTaskCommandAttributes {
                                    activity_id: "activity".into(),
                                    activity_type: Some(tokeira_proto::common::ActivityType {
                                        name: "activity".into(),
                                    }),
                                    task_queue: Some(queue(activities)),
                                    start_to_close_timeout: Some(prost_types::Duration {
                                        seconds: 600,
                                        nanos: 0,
                                    }),
                                    ..Default::default()
                                },
                            ),
                        ),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ))
            .await
            .expect("schedule activity");
    }

    async fn start(&self, workflow: &str) {
        self.start_on(workflow, QUEUE).await;
    }

    async fn start_on(&self, workflow: &str, on: &str) {
        self.grpc
            .start_workflow_execution(Request::new(
                workflowservice::StartWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_id: workflow.into(),
                    workflow_type: Some(tokeira_proto::common::WorkflowType {
                        name: "example".into(),
                    }),
                    task_queue: Some(queue(on)),
                    request_id: format!("start-{workflow}"),
                    ..Default::default()
                },
            ))
            .await
            .expect("start workflow");
    }

    async fn set_current(&self, build: &str) {
        self.grpc
            .set_worker_deployment_current_version(Request::new(
                workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                    namespace: "default".into(),
                    deployment_name: DEPLOYMENT.into(),
                    build_id: build.into(),
                    identity: "operator".into(),
                    allow_no_pollers: true,
                    ..Default::default()
                },
            ))
            .await
            .expect("set current");
    }

    async fn set_ramp(&self, build: &str, percentage: f32) {
        self.grpc
            .set_worker_deployment_ramping_version(Request::new(
                workflowservice::SetWorkerDeploymentRampingVersionRequest {
                    namespace: "default".into(),
                    deployment_name: DEPLOYMENT.into(),
                    build_id: build.into(),
                    percentage,
                    identity: "operator".into(),
                    allow_no_pollers: true,
                    ..Default::default()
                },
            ))
            .await
            .expect("set ramping");
    }
}

#[tokio::test(start_paused = true)]
async fn a_cutover_while_an_old_worker_waits_sends_new_starts_to_the_new_version() {
    let f = Fixture::new().await;
    // The old worker takes a start before the cutover, then waits again.
    let old = f.park(None).await;
    f.start("before").await;
    let before = old.await.unwrap();
    assert_eq!(before.workflow_execution.unwrap().workflow_id, "before");
    let old = f.park(None).await;

    f.set_current("blue").await;
    // The second start finds the routing that the first one read.
    for workflow in ["after-1", "after-2"] {
        f.start(workflow).await;
        assert_eq!(f.poll(Some("blue")).await.as_deref(), Some(workflow));
    }
    assert!(!old.is_finished(), "the old worker keeps waiting");
    old.abort();
}

// A routing change takes the waiting tasks to the workers that already wait for
// them, in every direction, without another poll or a discovery pass.
#[tokio::test(start_paused = true)]
async fn a_routing_change_reaches_the_workers_that_already_wait() {
    let builds = [None, Some("blue"), Some("green")];
    for from in builds {
        for to in builds.into_iter().filter(|to| *to != from) {
            let f = Fixture::new().await;
            f.set_current(from.unwrap_or_default()).await;
            f.start("waiting").await;
            let new = f.park(to).await;

            let changed = tokio::time::Instant::now();
            f.set_current(to.unwrap_or_default()).await;
            let task = new.await.unwrap();
            assert_eq!(
                task.workflow_execution
                    .map(|execution| execution.workflow_id)
                    .as_deref(),
                Some("waiting"),
                "{from:?} to {to:?}"
            );
            assert!(changed.elapsed().is_zero(), "{from:?} to {to:?}");
            assert_eq!(f.poll(from).await, None, "{from:?} to {to:?}");
        }
    }
}

const STARTS: usize = 40;

/// Forty workflow IDs, and those of them that a 25% ramp selects.
fn workflows() -> (BTreeSet<String>, BTreeSet<String>) {
    let all: BTreeSet<_> = (0..STARTS).map(|index| format!("ramp-{index}")).collect();
    let ramped: BTreeSet<_> = all
        .iter()
        .filter(|workflow| ramp_threshold(workflow) <= 25.0)
        .cloned()
        .collect();
    assert!(!ramped.is_empty() && ramped.len() < STARTS);
    (all, ramped)
}

/// v1.32.0's ramp threshold of a workflow ID, on its scale of 0 to 100
/// (`calcRampThreshold`, common/worker_versioning/worker_versioning.go:951 @ v1.32.0).
fn ramp_threshold(workflow: &str) -> f64 {
    100.0
        * (f64::from(tokeira_runtime::fingerprint32(workflow.as_bytes()))
            / (f64::from(u32::MAX) + 1.0))
}

// A version takes from the waiting unversioned tasks exactly the share that its
// ramp gives it, and the unversioned worker still receives the rest.
#[tokio::test(start_paused = true)]
async fn a_ramping_version_takes_only_its_share_of_the_waiting_tasks() {
    let f = Fixture::new().await;
    let (all, ramped) = workflows();
    for workflow in &all {
        f.start(workflow).await;
    }
    f.set_ramp("green", 25.0).await;

    assert_eq!(f.poll_all(Some("green")).await, ramped);
    assert_eq!(f.poll_all(None).await, &all - &ramped);
}

// Making a version current while another ramps leaves the ramp its share of the
// tasks that already wait.
#[tokio::test(start_paused = true)]
async fn a_promotion_leaves_a_concurrent_ramp_its_share_of_the_waiting_tasks() {
    let f = Fixture::new().await;
    let (all, ramped) = workflows();
    for workflow in &all {
        f.start(workflow).await;
    }
    f.set_ramp("green", 25.0).await;
    f.set_current("blue").await;

    assert_eq!(f.poll_all(Some("blue")).await, &all - &ramped);
    assert_eq!(f.poll_all(Some("green")).await, ramped);
}

#[tokio::test(start_paused = true)]
async fn a_promotion_leaves_a_concurrent_ramp_its_share_of_the_waiting_activities() {
    let f = Fixture::new().await;
    let (all, ramped) = workflows();
    for workflow in &all {
        f.start_with_activity(workflow, QUEUE).await;
    }
    f.set_ramp("green", 25.0).await;
    f.set_current("blue").await;

    while f.waiting_activities(None).await > 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(f.waiting_activities(Some("green")).await, ramped.len());
    assert_eq!(
        f.waiting_activities(Some("blue")).await,
        all.len() - ramped.len()
    );
}

#[tokio::test(start_paused = true)]
async fn a_routing_change_takes_waiting_activities_to_the_workers_that_already_wait() {
    let builds = [None, Some("blue"), Some("green")];
    for from in builds {
        for to in builds.into_iter().filter(|to| *to != from) {
            let f = Fixture::new().await;
            f.set_current(from.unwrap_or_default()).await;
            f.start_with_activity("waiting", UNVERSIONED).await;
            let new = f.park_activity(to).await;

            let changed = tokio::time::Instant::now();
            f.set_current(to.unwrap_or_default()).await;
            let task = new.await.unwrap();
            assert_eq!(
                task.workflow_execution
                    .map(|execution| execution.workflow_id)
                    .as_deref(),
                Some("waiting"),
                "{from:?} to {to:?}"
            );
            assert!(changed.elapsed().is_zero(), "{from:?} to {to:?}");
            assert!(f.poll_all_activities(from).await.is_empty());
        }
    }
}

// The activities that wait under a named version are shared out like those that
// wait for unversioned workers.
#[tokio::test(start_paused = true)]
async fn a_ramping_version_takes_only_its_share_of_a_versions_waiting_activities() {
    for ramp in [25.0, 100.0] {
        let f = Fixture::new().await;
        let (all, share) = workflows();
        let ramped = if ramp < 100.0 { share } else { all.clone() };
        f.set_current("blue").await;
        for workflow in &all {
            f.start_with_activity(workflow, UNVERSIONED).await;
        }
        f.set_ramp("green", ramp).await;
        // They move with the change, before any worker polls.
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(f.waiting_activities(Some("green")).await, ramped.len());
        assert_eq!(f.poll_all_activities(Some("green")).await, ramped);
        assert_eq!(f.poll_all_activities(Some("blue")).await, &all - &ramped);
    }
}

/// The first task of an Update-with-Start brings the update along when it is handed to
/// a worker that already waits, so a worker that answers the update and ends the
/// workflow in that one task loses nothing, also when the start replaces a running
/// workflow (`service/history/api/multioperation/api.go:235-283 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_first_task_that_closes_the_workflow_answers_its_update() {
    for replaces in [false, true] {
        let f = Fixture::new().await;
        // A start hands its task over only once the node knows the queue's routing.
        let earlier = if replaces { "workflow" } else { "earlier" };
        f.start(earlier).await;
        assert_eq!(f.poll(None).await.as_deref(), Some(earlier));
        let worker = f.park(None).await;
        let operations = [
            operation::Operation::StartWorkflow(workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "workflow".into(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "example".into(),
                }),
                task_queue: Some(queue(QUEUE)),
                request_id: "update-with-start".into(),
                workflow_id_conflict_policy: enums::WorkflowIdConflictPolicy::TerminateExisting
                    as i32,
                ..Default::default()
            }),
            operation::Operation::UpdateWorkflow(workflowservice::UpdateWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "workflow".into(),
                    run_id: String::new(),
                }),
                wait_policy: Some(update::WaitPolicy {
                    lifecycle_stage: enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
                }),
                request: Some(update::Request {
                    meta: Some(update::Meta {
                        update_id: "update".into(),
                        identity: "client".into(),
                    }),
                    input: Some(update::Input {
                        name: "update".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ]
        .map(|operation| Operation {
            operation: Some(operation),
        });
        let call = {
            let grpc = f.grpc.clone();
            let request = workflowservice::ExecuteMultiOperationRequest {
                namespace: "default".into(),
                operations: operations.into(),
                ..Default::default()
            };
            tokio::spawn(async move { grpc.execute_multi_operation(Request::new(request)).await })
        };

        let task = worker.await.unwrap();
        let [sent] = &task.messages[..] else {
            panic!(
                "replaces: {replaces}, the task's messages: {:?}",
                task.messages
            );
        };
        assert_eq!(sent.protocol_instance_id, "update");
        let done = update::outcome::Value::Success(tokeira_proto::common::Payloads {
            payloads: vec![tokeira_proto::common::Payload {
                data: b"done".to_vec(),
                ..Default::default()
            }],
        });
        let acceptance = update::Acceptance {
            accepted_request_message_id: sent.id.clone(),
            accepted_request_sequencing_event_id: 2,
            ..Default::default()
        };
        let response = update::Response {
            meta: Some(update::Meta {
                update_id: "update".into(),
                identity: "worker".into(),
            }),
            outcome: Some(update::Outcome {
                value: Some(done.clone()),
            }),
        };
        let messages: Vec<_> = [
            ("Acceptance", acceptance.encode_to_vec()),
            ("Response", response.encode_to_vec()),
        ]
        .into_iter()
        .map(|(name, value)| protocol::Message {
            id: name.into(),
            protocol_instance_id: "update".into(),
            body: Some(prost_types::Any {
                type_url: format!("type.googleapis.com/temporal.api.update.v1.{name}"),
                value,
            }),
            ..Default::default()
        })
        .collect();
        let mut commands: Vec<_> = messages
            .iter()
            .map(|message| command::Command {
                command_type: enums::CommandType::ProtocolMessage as i32,
                attributes: Some(
                    command::command::Attributes::ProtocolMessageCommandAttributes(
                        command::ProtocolMessageCommandAttributes {
                            message_id: message.id.clone(),
                        },
                    ),
                ),
                ..Default::default()
            })
            .collect();
        commands.push(command::Command {
            command_type: enums::CommandType::CompleteWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                    Default::default(),
                ),
            ),
            ..Default::default()
        });
        f.grpc
            .respond_workflow_task_completed(Request::new(
                workflowservice::RespondWorkflowTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: task.task_token,
                    identity: "worker".into(),
                    commands,
                    messages,
                    ..Default::default()
                },
            ))
            .await
            .expect("complete the workflow");

        let answers = call.await.unwrap().expect("the update's outcome");
        let [_, answer] = &answers.get_ref().responses[..] else {
            panic!("two answers");
        };
        let Some(response::Response::UpdateWorkflow(answer)) = &answer.response else {
            panic!("the update's answer: {answer:?}");
        };
        assert_eq!(
            answer
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.value.as_ref()),
            Some(&done),
            "replaces: {replaces}"
        );
        let run = f
            .grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: task.workflow_execution,
                },
            ))
            .await
            .expect("describe")
            .into_inner()
            .workflow_execution_info
            .unwrap();
        assert_eq!(run.status, enums::WorkflowExecutionStatus::Completed as i32);
    }
}

// No SDK polls activities on its sticky queue, but a poll that does waits for
// everyone's work there, and its activity still starts on the worker's version
// (service/matching/task_queue_partition_manager.go:747-763 and
// service/history/api/recordactivitytaskstarted/api.go:187-193,260-264 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_versioned_activity_poll_on_a_sticky_queue_takes_unversioned_work() {
    for kind in [enums::TaskQueueKind::Sticky, enums::TaskQueueKind::Normal] {
        let f = Fixture::new().await;
        f.start_with_activity_on("own", UNVERSIONED, "own").await;
        let mut request = activity_poll_request(Some("blue"), "5S");
        let sticky = kind == enums::TaskQueueKind::Sticky;
        request.get_mut().task_queue = Some(tokeira_proto::taskqueue::TaskQueue {
            name: "own".into(),
            kind: kind as i32,
            normal_name: if sticky { QUEUE.into() } else { String::new() },
        });
        let task = f
            .grpc
            .poll_activity_task_queue(request)
            .await
            .expect("poll")
            .into_inner();
        assert_eq!(!task.task_token.is_empty(), sticky, "{kind:?}");
        if !sticky {
            continue;
        }
        let described = f
            .grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: task.workflow_execution,
                },
            ))
            .await
            .expect("describe")
            .into_inner();
        let activity = &described.pending_activities[0];
        let version = activity.last_deployment_version.as_ref().unwrap();
        assert_eq!(version.build_id, "blue");
    }
}
