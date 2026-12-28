//! Request checks observed through the gRPC service: worker responses,
//! namespaces, and the search attributes a start sets
//! (`service/frontend/workflow_handler.go`,
//! `service/frontend/namespace_handler.go`,
//! `common/searchattribute/validator.go @ v1.32.0`).

use super::{namespace_call_authorization::AdmissionProbe, *};
use bytes::Bytes;
use http_body_util::Full;
use proptest::prelude::*;
use prost::Message as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokeira_edge::grpc::deadline::CallDeadlineLayer;
use tokeira_proto::{
    common::{
        ActivityType, Payload, Payloads, Priority, ResetOptions, RetryPolicy, SearchAttributes,
        WorkflowExecution, reset_options::Target,
    },
    failure::{Failure, failure::FailureInfo},
    history::{HistoryEvent, history_event::Attributes},
    public::temporal::api::{
        batch::v1 as proto_batch,
        command::v1::{
            Command, ContinueAsNewWorkflowExecutionCommandAttributes,
            ScheduleActivityTaskCommandAttributes, StartChildWorkflowExecutionCommandAttributes,
            command,
        },
        deployment::v1 as deployment,
        errordetails::v1::ResourceExhaustedFailure,
        query::v1::{WorkflowQuery, WorkflowQueryResult},
        workflow::v1::{
            PostResetOperation, VersioningOverride as RouteOverride, WorkflowExecutionOptions,
            post_reset_operation, versioning_override::Override as Route,
        },
    },
    taskqueue::TaskQueue,
};
use tokeira_storage::{
    BuildId, ConflictToken, DeploymentCasResult, DeploymentKey, DeploymentName, DrainageInfo,
    StoredWorkerDeployment, VersionDrainageStatus, VersionTaskQueue, WorkerDeploymentVersionStatus,
    codec,
    memory::{RUN_STATE_EXTENSION_SECTION, SNAPSHOT_EXTENSION_MAGIC},
};
use tokio::sync::Notify;
use tower::{Layer, ServiceExt};
use workflowservice::{
    execute_multi_operation_request::{
        Operation as MultiOperationItem, operation::Operation as MultiOperationLeg,
    },
    start_batch_operation_request::Operation as BatchOperation,
};

#[path = "command_validation.rs"]
mod command_validation;

#[path = "keyword_list_presence.rs"]
mod keyword_list_presence;

#[path = "time_skipping.rs"]
mod time_skipping;

#[path = "update_outcomes.rs"]
mod update_outcomes;

#[path = "workflow_options.rs"]
mod workflow_options;

const TIME_SKIPPING: &str = "The Time-Skipping feature is not enabled for namespace.";
const QUEUE: &str = "validation";
#[cfg(feature = "test-support")]
#[path = "current_run.rs"]
mod current_run;
#[cfg(feature = "test-support")]
#[path = "shard_answers.rs"]
mod shard_answers;

const WORKFLOW: &str = "validation";
const ACTIVITY: &str = "activity";
const NOT_APPLICATION_FAILURE: &str = "Failure must have ApplicationFailureInfo.";
const IDENTITY_TOO_LONG: &str = "Identity length exceeds limit.";

fn queue() -> Option<TaskQueue> {
    Some(TaskQueue {
        name: QUEUE.into(),
        ..Default::default()
    })
}

fn start_request(workflow_id: &str) -> workflowservice::StartWorkflowExecutionRequest {
    workflowservice::StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: workflow_id.into(),
        workflow_type: Some(tokeira_proto::common::WorkflowType {
            name: "validation".into(),
        }),
        task_queue: queue(),
        ..Default::default()
    }
}

fn refused(status: tonic::Status) -> String {
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert!(status.details().is_empty(), "a plain InvalidArgument");
    status.message().to_owned()
}

/// A workflow with one activity task handed to a worker.
struct ActivityTask {
    grpc: WorkflowServiceGrpc,
    run_id: String,
    token: Vec<u8>,
}

impl ActivityTask {
    /// Schedule one activity that fails for good on its first failure, and
    /// poll its task.
    async fn new() -> Self {
        let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
        let run = grpc
            .start_workflow_execution(Request::new(start_request(WORKFLOW)))
            .await
            .unwrap()
            .into_inner();
        let task = grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: "worker".into(),
            commands: vec![Command {
                command_type: enums::CommandType::ScheduleActivityTask as i32,
                attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                    ScheduleActivityTaskCommandAttributes {
                        activity_id: ACTIVITY.into(),
                        activity_type: Some(ActivityType {
                            name: "activity".into(),
                        }),
                        task_queue: queue(),
                        start_to_close_timeout: Some(prost_types::Duration {
                            seconds: 60,
                            nanos: 0,
                        }),
                        retry_policy: Some(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap();
        let activity = grpc
            .poll_activity_task_queue(worker_poll(workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!activity.task_token.is_empty());
        Self {
            grpc,
            run_id: run.run_id,
            token: activity.task_token,
        }
    }

    async fn fail(
        &self,
        failure: Option<Failure>,
    ) -> Result<workflowservice::RespondActivityTaskFailedResponse, tonic::Status> {
        self.fail_as(failure, "worker").await
    }

    async fn fail_as(
        &self,
        failure: Option<Failure>,
        identity: &str,
    ) -> Result<workflowservice::RespondActivityTaskFailedResponse, tonic::Status> {
        self.grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    task_token: self.token.clone(),
                    failure,
                    identity: identity.into(),
                    ..Default::default()
                },
            ))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn fail_by_id(
        &self,
        workflow_id: &str,
        activity_id: &str,
        identity: &str,
        failure: Option<Failure>,
    ) -> Result<(), tonic::Status> {
        self.grpc
            .respond_activity_task_failed_by_id(Request::new(
                workflowservice::RespondActivityTaskFailedByIdRequest {
                    namespace: "default".into(),
                    workflow_id: workflow_id.into(),
                    run_id: self.run_id.clone(),
                    activity_id: activity_id.into(),
                    failure,
                    identity: identity.into(),
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ())
    }

    async fn events(&self) -> Vec<HistoryEvent> {
        self.grpc
            .get_workflow_execution_history(Request::new(
                workflowservice::GetWorkflowExecutionHistoryRequest {
                    namespace: "default".into(),
                    execution: Some(WorkflowExecution {
                        workflow_id: WORKFLOW.into(),
                        run_id: self.run_id.clone(),
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap()
            .events
    }

    /// The failure of the ActivityTaskFailed event, when the activity failed.
    async fn recorded_failure(&self) -> Option<Option<Failure>> {
        self.events()
            .await
            .into_iter()
            .find_map(|event| match event.attributes {
                Some(Attributes::ActivityTaskFailedEventAttributes(attributes)) => {
                    Some(attributes.failure)
                }
                _ => None,
            })
    }
}

fn failure_with(info: Option<FailureInfo>) -> Failure {
    Failure {
        message: "failed".into(),
        failure_info: info,
        ..Default::default()
    }
}

fn application_failure() -> Failure {
    failure_with(Some(
        FailureInfo::ApplicationFailureInfo(Default::default()),
    ))
}

fn non_application_failures() -> Vec<(&'static str, Failure)> {
    vec![
        (
            "timeout",
            failure_with(Some(FailureInfo::TimeoutFailureInfo(Default::default()))),
        ),
        (
            "server",
            failure_with(Some(FailureInfo::ServerFailureInfo(Default::default()))),
        ),
        (
            "canceled",
            failure_with(Some(FailureInfo::CanceledFailureInfo(Default::default()))),
        ),
        (
            "terminated",
            failure_with(Some(FailureInfo::TerminatedFailureInfo(Default::default()))),
        ),
        ("no info", failure_with(None)),
    ]
}

fn long_identity() -> String {
    "i".repeat(1001)
}

fn oversized(mut failure: Failure) -> Failure {
    failure.message = "x".repeat(2 * 1024 * 1024 + 1);
    failure
}

/// By token a failure must be an application failure, or absent
/// (service/frontend/workflow_handler.go:1827-1908; errors.go:42 @ v1.32.0).
#[tokio::test]
async fn respond_activity_task_failed_refuses_a_failure_that_is_not_an_application_failure() {
    let task = ActivityTask::new().await;
    for (kind, failure) in non_application_failures() {
        let status = task.fail(Some(failure)).await.unwrap_err();
        assert_eq!(refused(status), NOT_APPLICATION_FAILURE, "{kind}");
    }
    // An oversized failure of another kind is refused, not replaced.
    let status = task
        .fail(Some(oversized(failure_with(None))))
        .await
        .unwrap_err();
    assert_eq!(refused(status), NOT_APPLICATION_FAILURE);
    // The failure's kind is judged before the identity's length.
    let status = task
        .fail_as(Some(failure_with(None)), &long_identity())
        .await
        .unwrap_err();
    assert_eq!(refused(status), NOT_APPLICATION_FAILURE);
    let status = task
        .fail_as(Some(application_failure()), &long_identity())
        .await
        .unwrap_err();
    assert_eq!(refused(status), IDENTITY_TOO_LONG);
    // Nothing above failed the activity.
    assert_eq!(task.recorded_failure().await, None);

    // An application failure is accepted and recorded.
    assert!(
        task.fail(Some(application_failure()))
            .await
            .unwrap()
            .failures
            .is_empty()
    );
    let recorded = task.recorded_failure().await.expect("the activity failed");
    assert_eq!(recorded.expect("a failure is recorded").message, "failed");
}

/// The token is admitted before the failure is judged.
#[tokio::test]
async fn respond_activity_task_failed_checks_the_token_before_the_failure() {
    let task = ActivityTask::new().await;
    let status = task
        .grpc
        .respond_activity_task_failed(Request::new(
            workflowservice::RespondActivityTaskFailedRequest {
                namespace: "default".into(),
                task_token: b"not a token".to_vec(),
                failure: Some(failure_with(None)),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_ne!(status.message(), NOT_APPLICATION_FAILURE);
    assert_eq!(task.recorded_failure().await, None);
}

/// An absent failure is accepted, and the event records none
/// (service/history/api/respondactivitytaskfailed/api.go @ v1.32.0).
#[tokio::test]
async fn an_absent_activity_failure_is_recorded_as_absent() {
    let task = ActivityTask::new().await;
    task.fail(None).await.unwrap();
    assert_eq!(
        task.recorded_failure().await,
        Some(None),
        "the ActivityTaskFailed event has no failure"
    );
}

/// An oversized application failure is still replaced by a server failure
/// (service/frontend/workflow_handler.go:1884-1898 @ v1.32.0).
#[tokio::test]
async fn an_oversized_application_failure_is_still_replaced() {
    let task = ActivityTask::new().await;
    let response = task
        .fail(Some(oversized(application_failure())))
        .await
        .unwrap();
    assert_eq!(response.failures.len(), 1);
    assert_eq!(response.failures[0].message, "Failure exceeds size limit.");
    let recorded = task
        .recorded_failure()
        .await
        .expect("the activity failed")
        .expect("a failure is recorded");
    assert_eq!(recorded.message, "Failure exceeds size limit.");
}

/// By ID there is no check of the failure's kind
/// (service/frontend/workflow_handler.go:1917-2023 @ v1.32.0).
#[tokio::test]
async fn respond_activity_task_failed_by_id_accepts_any_failure_kind() {
    for (kind, failure) in non_application_failures() {
        let task = ActivityTask::new().await;
        task.fail_by_id(WORKFLOW, ACTIVITY, "worker", Some(failure))
            .await
            .unwrap_or_else(|status| panic!("{kind}: {status:?}"));
        assert!(task.recorded_failure().await.is_some(), "{kind}");
    }
}

/// The responses by ID check the activity ID, the identity's length, and the
/// workflow ID, in that order and before the payload limits
/// (service/frontend/workflow_handler.go:1526-1539, 1719-1736, 1931-1947,
/// 2135-2151 @ v1.32.0). This service serves no standalone activities, so a
/// response without a workflow ID has nowhere to go.
#[tokio::test]
async fn activity_responses_by_id_check_the_ids_and_the_identity_in_order() {
    const ACTIVITY_ID_NOT_SET: &str = "ActivityId is not set on request.";
    const WORKFLOW_ID_NOT_SET: &str = "WorkflowId is not set on request.";
    let task = ActivityTask::new().await;
    let big = Payloads {
        payloads: vec![Payload {
            data: vec![b'x'; 2 * 1024 * 1024 + 1],
            ..Default::default()
        }],
    };

    // (workflow ID, activity ID, identity) and the first fault's text.
    let long = long_identity();
    let cases: [(&str, &str, &str, &str); 5] = [
        ("", "", &long, ACTIVITY_ID_NOT_SET),
        (WORKFLOW, "", "worker", ACTIVITY_ID_NOT_SET),
        ("", ACTIVITY, &long, IDENTITY_TOO_LONG),
        ("", ACTIVITY, "worker", WORKFLOW_ID_NOT_SET),
        // Last: here the heartbeat, which checks no identity, is accepted.
        (WORKFLOW, ACTIVITY, &long, IDENTITY_TOO_LONG),
    ];
    for (workflow_id, activity_id, identity, text) in cases {
        let case = format!("{workflow_id:?} {activity_id:?} {}", identity.len());
        let status = task
            .grpc
            .respond_activity_task_completed_by_id(Request::new(
                workflowservice::RespondActivityTaskCompletedByIdRequest {
                    namespace: "default".into(),
                    workflow_id: workflow_id.into(),
                    run_id: task.run_id.clone(),
                    activity_id: activity_id.into(),
                    result: Some(big.clone()),
                    identity: identity.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(refused(status), text, "completed {case}");

        let status = task
            .fail_by_id(
                workflow_id,
                activity_id,
                identity,
                Some(oversized(application_failure())),
            )
            .await
            .unwrap_err();
        assert_eq!(refused(status), text, "failed {case}");

        let status = task
            .grpc
            .respond_activity_task_canceled_by_id(Request::new(
                workflowservice::RespondActivityTaskCanceledByIdRequest {
                    namespace: "default".into(),
                    workflow_id: workflow_id.into(),
                    run_id: task.run_id.clone(),
                    activity_id: activity_id.into(),
                    details: Some(big.clone()),
                    identity: identity.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(refused(status), text, "canceled {case}");

        // The heartbeat checks no identity.
        let heartbeat = task
            .grpc
            .record_activity_task_heartbeat_by_id(Request::new(
                workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                    namespace: "default".into(),
                    workflow_id: workflow_id.into(),
                    run_id: task.run_id.clone(),
                    activity_id: activity_id.into(),
                    details: Some(big.clone()),
                    identity: identity.into(),
                    ..Default::default()
                },
            ))
            .await;
        if text == IDENTITY_TOO_LONG {
            if workflow_id.is_empty() {
                assert_eq!(
                    refused(heartbeat.unwrap_err()),
                    WORKFLOW_ID_NOT_SET,
                    "heartbeat {case}"
                );
            }
            // With a workflow ID the heartbeat passes these checks, and its
            // oversized details go on to fail the activity.
        } else {
            assert_eq!(refused(heartbeat.unwrap_err()), text, "heartbeat {case}");
        }
        if !(text == IDENTITY_TOO_LONG && !workflow_id.is_empty()) {
            // Every refusal above failed nothing.
            assert_eq!(task.recorded_failure().await, None, "{case}");
        }
    }
    let recorded = task
        .recorded_failure()
        .await
        .expect("the accepted heartbeat failed the activity")
        .expect("a failure is recorded");
    assert_eq!(recorded.message, "Heartbeat details exceed size limit.");
}

/// An over-long identity is refused on the task responses by token too
/// (service/frontend/workflow_handler.go:1218, 1281, 1656, 2072 @ v1.32.0).
#[tokio::test]
async fn task_responses_by_token_refuse_an_over_long_identity() {
    let task = ActivityTask::new().await;
    let status = task
        .grpc
        .respond_activity_task_completed(Request::new(
            workflowservice::RespondActivityTaskCompletedRequest {
                namespace: "default".into(),
                task_token: task.token.clone(),
                identity: long_identity(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused(status), IDENTITY_TOO_LONG);
    let status = task
        .grpc
        .respond_activity_task_canceled(Request::new(
            workflowservice::RespondActivityTaskCanceledRequest {
                namespace: "default".into(),
                task_token: task.token.clone(),
                identity: long_identity(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused(status), IDENTITY_TOO_LONG);
    // An identity of exactly the limit passes.
    task.grpc
        .respond_activity_task_completed(Request::new(
            workflowservice::RespondActivityTaskCompletedRequest {
                namespace: "default".into(),
                task_token: task.token.clone(),
                identity: "i".repeat(1000),
                ..Default::default()
            },
        ))
        .await
        .unwrap();

    // Workflow task responses.
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    grpc.start_workflow_execution(Request::new(start_request(WORKFLOW)))
        .await
        .unwrap();
    let workflow_task = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(),
            identity: "worker".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let status = grpc
        .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: workflow_task.task_token.clone(),
            identity: long_identity(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused(status), IDENTITY_TOO_LONG);
    let status = grpc
        .respond_workflow_task_failed(Request::new(
            workflowservice::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: workflow_task.task_token.clone(),
                identity: long_identity(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused(status), IDENTITY_TOO_LONG);
    // The task is still there to complete.
    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        namespace: "default".into(),
        task_token: workflow_task.task_token,
        identity: "worker".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
}

// ── Namespaces ──

const RETENTION_NOT_SET: &str = "A valid retention period is not set on request.";

fn period(seconds: i64, nanos: i32) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos })
}

fn register(
    namespace: &str,
    retention: Option<prost_types::Duration>,
) -> workflowservice::RegisterNamespaceRequest {
    workflowservice::RegisterNamespaceRequest {
        namespace: namespace.into(),
        workflow_execution_retention_period: retention,
        ..Default::default()
    }
}

async fn retention_of(grpc: &WorkflowServiceGrpc, namespace: &str) -> prost_types::Duration {
    let described = grpc
        .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
            namespace: namespace.into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let config = described.config.unwrap();
    assert_eq!(
        config.bad_binaries,
        Some(Default::default()),
        "an empty BadBinaries, not none"
    );
    config.workflow_execution_retention_ttl.unwrap()
}

/// RegisterNamespace: the global flag, then the retention, then the name's
/// existence (service/frontend/namespace_handler.go:97-135, 1116-1132
/// @ v1.32.0).
#[tokio::test]
async fn register_namespace_validates_the_retention_it_is_given() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;

    let refused_retentions = [
        ("missing", None),
        ("zero", period(0, 0)),
        ("59 min 59 s", period(3599, 0)),
        ("just under an hour", period(3599, 999_999_999)),
        ("negative", period(-3600, 0)),
        ("negative nanoseconds", period(0, -1)),
        ("mixed signs", period(3600, -1)),
        ("mixed signs the other way", period(-1, 1)),
    ];
    for (case, retention) in refused_retentions {
        let status = grpc
            .register_namespace(Request::new(register("fresh", retention)))
            .await
            .unwrap_err();
        assert_eq!(refused(status), RETENTION_NOT_SET, "{case}");
        // A bad retention on an existing name gives the retention error too.
        let status = grpc
            .register_namespace(Request::new(register("default", retention)))
            .await
            .unwrap_err();
        assert_eq!(refused(status), RETENTION_NOT_SET, "{case} on a taken name");
    }
    let status = grpc
        .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
            namespace: "fresh".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "nothing was registered");

    // Exactly an hour is accepted and echoed.
    grpc.register_namespace(Request::new(register("hour", period(3600, 0))))
        .await
        .unwrap();
    assert_eq!(retention_of(&grpc, "hour").await, period(3600, 0).unwrap());

    // Over 100 years is capped, and the capped value echoed.
    grpc.register_namespace(Request::new(register("forever", period(i64::MAX, 0))))
        .await
        .unwrap();
    assert_eq!(
        retention_of(&grpc, "forever").await,
        period(100 * 365 * 24 * 60 * 60, 0).unwrap()
    );

    // A global namespace is refused, before the retention is looked at.
    for retention in [None, period(86_400, 0)] {
        let status = grpc
            .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
                is_global_namespace: true,
                ..register("global", retention)
            }))
            .await
            .unwrap_err();
        assert_eq!(
            refused(status),
            "Cannot register global namespace when not enabled"
        );
    }

    // With a valid retention a taken name is still a duplicate.
    let status = grpc
        .register_namespace(Request::new(register("hour", period(3600, 0))))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::AlreadyExists);
}

/// A namespace name over the ID length limit is refused with the length text,
/// on RegisterNamespace and on every call that names a namespace
/// (common/rpc/interceptor/namespace_validator.go:117-136;
/// service/frontend/workflow_handler.go:461, 6855-6864 @ v1.32.0).
#[tokio::test]
async fn a_namespace_name_over_the_limit_is_refused_with_the_length_text() {
    const TOO_LONG: &str = "Namespace length exceeds limit.";
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let long = "n".repeat(1001);
    let multi_byte = "\u{20ac}".repeat(334);

    for name in [&long, &multi_byte] {
        let status = grpc
            .register_namespace(Request::new(register(name, period(86_400, 0))))
            .await
            .unwrap_err();
        assert_eq!(refused(status), TOO_LONG);

        let mut start = start_request(WORKFLOW);
        start.namespace = name.clone();
        let status = grpc
            .start_workflow_execution(Request::new(start))
            .await
            .unwrap_err();
        assert_eq!(refused(status), TOO_LONG);

        let status = grpc
            .update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
                namespace: name.clone(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(refused(status), TOO_LONG);
    }

    // A name of exactly the limit is looked up like any other.
    let at = "n".repeat(1000);
    let mut start = start_request(WORKFLOW);
    start.namespace = at.clone();
    let status = grpc
        .start_workflow_execution(Request::new(start))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    grpc.register_namespace(Request::new(register(&at, period(86_400, 0))))
        .await
        .unwrap();
}

fn update_retention(
    namespace: &str,
    retention: Option<prost_types::Duration>,
) -> workflowservice::UpdateNamespaceRequest {
    workflowservice::UpdateNamespaceRequest {
        namespace: namespace.into(),
        config: Some(
            tokeira_proto::public::temporal::api::namespace::v1::NamespaceConfig {
                workflow_execution_retention_ttl: retention,
                ..Default::default()
            },
        ),
        ..Default::default()
    }
}

/// UpdateNamespace validates a retention the request carries, after the state
/// and before a promotion, and stores it
/// (service/frontend/namespace_handler.go:406, 456-489, 558-571 @ v1.32.0).
#[tokio::test]
async fn update_namespace_validates_and_stores_a_retention() {
    const INVALID_STATE: &str = "Invalid namespace state update.";
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    grpc.register_namespace(Request::new(register("tenant", period(86_400, 0))))
        .await
        .unwrap();

    // Two hours are stored, and echoed by the response and by Describe.
    let response = grpc
        .update_namespace(Request::new(update_retention("tenant", period(7200, 0))))
        .await
        .unwrap()
        .into_inner();
    let config = response.config.unwrap();
    assert_eq!(config.workflow_execution_retention_ttl, period(7200, 0));
    assert_eq!(
        config.bad_binaries,
        Some(Default::default()),
        "an empty BadBinaries, not none"
    );
    assert_eq!(
        retention_of(&grpc, "tenant").await,
        period(7200, 0).unwrap()
    );

    // Thirty minutes, a present zero and a malformed period are refused, and
    // the record keeps its retention.
    for retention in [
        period(1800, 0),
        period(0, 0),
        period(-1, 0),
        period(3600, -1),
    ] {
        let status = grpc
            .update_namespace(Request::new(update_retention("tenant", retention)))
            .await
            .unwrap_err();
        assert_eq!(refused(status), RETENTION_NOT_SET, "{retention:?}");
        assert_eq!(
            retention_of(&grpc, "tenant").await,
            period(7200, 0).unwrap()
        );
    }

    // No config, and a config without a retention, change nothing.
    grpc.update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
        namespace: "tenant".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    grpc.update_namespace(Request::new(update_retention("tenant", None)))
        .await
        .unwrap();
    assert_eq!(
        retention_of(&grpc, "tenant").await,
        period(7200, 0).unwrap()
    );

    // The state is judged before the retention.
    grpc.update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
        update_info: Some(
            tokeira_proto::public::temporal::api::namespace::v1::UpdateNamespaceInfo {
                state: enums::NamespaceState::Deprecated as i32,
                ..Default::default()
            },
        ),
        ..update_retention("tenant", period(10_800, 0))
    }))
    .await
    .unwrap();
    assert_eq!(
        retention_of(&grpc, "tenant").await,
        period(10_800, 0).unwrap()
    );
    let status = grpc
        .update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
            update_info: Some(
                tokeira_proto::public::temporal::api::namespace::v1::UpdateNamespaceInfo {
                    state: enums::NamespaceState::Registered as i32,
                    ..Default::default()
                },
            ),
            ..update_retention("tenant", period(1800, 0))
        }))
        .await
        .unwrap_err();
    assert_eq!(refused(status), INVALID_STATE);

    // A promotion is refused after the retention, which answers to the global
    // minimum of a day when the request promotes.
    let promote = |retention| workflowservice::UpdateNamespaceRequest {
        promote_namespace: true,
        ..update_retention("tenant", retention)
    };
    let status = grpc
        .update_namespace(Request::new(promote(period(7200, 0))))
        .await
        .unwrap_err();
    assert_eq!(refused(status), RETENTION_NOT_SET);
    for request in [
        promote(period(86_400, 0)),
        workflowservice::UpdateNamespaceRequest {
            namespace: "tenant".into(),
            promote_namespace: true,
            ..Default::default()
        },
    ] {
        let status = grpc
            .update_namespace(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(
            refused(status),
            "global namespace is not enabled on this cluster, cannot update global namespace or \
             promote local namespace: tenant"
        );
    }
    // The refused promotions stored nothing.
    assert_eq!(
        retention_of(&grpc, "tenant").await,
        period(10_800, 0).unwrap()
    );
}

// ── Search attributes on a start ──

fn json(value: &str) -> Payload {
    Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        data: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn typed(value: &str, type_name: &str) -> Payload {
    let mut payload = json(value);
    payload
        .metadata
        .insert("type".to_owned(), type_name.as_bytes().to_vec());
    payload
}

fn nil() -> Payload {
    Payload {
        metadata: [("encoding".to_owned(), b"binary/null".to_vec())].into(),
        ..Default::default()
    }
}

fn attributes(fields: &[(&str, Payload)]) -> Option<SearchAttributes> {
    Some(SearchAttributes {
        indexed_fields: fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect(),
    })
}

/// A service whose `default` namespace has registered custom attributes.
async fn grpc_with_registered_attributes() -> WorkflowServiceGrpc {
    use tokeira_projection::{InMemoryVisibilityStore, SearchAttrType, VisibilityStore};
    let registry = InMemoryVisibilityStore::default();
    for (name, attr_type) in [
        ("CustomKeyword", SearchAttrType::Keyword),
        ("CustomInt", SearchAttrType::Int),
        ("CustomList", SearchAttrType::KeywordList),
        ("SpacedList", SearchAttrType::KeywordList),
        ("ClearedList", SearchAttrType::KeywordList),
    ] {
        registry
            .register_attr(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                name.to_owned(),
                attr_type,
            )
            .await
            .unwrap();
    }
    build_grpc_with_visibility(
        Arc::new(InMemoryStore::default()),
        vec![ResolvedNamespace::default()],
        Arc::new(tokeira_projection::VisibilityQueryService::new(registry)),
    )
    .await
}

/// The three calls that start a workflow, each given the same request fields.
#[derive(Clone, Copy, Debug)]
enum StartPath {
    Start,
    SignalWithStart,
    MultiOperation,
}

/// ExecuteMultiOperation makes history's checks of the start (the input and
/// memo limits and the versioning override) only when the call starts a new
/// run: with USE_EXISTING on a running workflow the update is applied without
/// them, and a frontend fault of the update's leaves such a start aborted
/// (service/history/api/multioperation/api.go:183-233, 344-352;
/// service/frontend/workflow_handler.go:806-844 @ v1.32.0).
/// The clock starts paused: no worker takes the applied update, so its wait
/// runs out on the test's clock.
#[tokio::test(start_paused = true)]
async fn a_multi_operation_checks_the_starts_input_only_when_it_starts_a_run() {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::update::v1 as update;
    use workflowservice::execute_multi_operation_request::{Operation, operation};

    const TOO_LARGE: &str = "Blob data size exceeds limit.";
    let grpc = grpc_with_registered_attributes().await;
    let oversized = |workflow_id: &str| {
        let mut start = start_request(workflow_id);
        start.input = Some(Payloads {
            payloads: vec![Payload {
                data: vec![b'x'; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        });
        start
    };

    // No workflow: the call would start one.
    assert_eq!(
        start_by(&grpc, StartPath::MultiOperation, oversized("new-run")).await,
        Err(TOO_LARGE.to_owned())
    );
    // The same behind sound search attributes.
    let mut start = oversized("new-run");
    start.search_attributes = attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]);
    assert_eq!(
        start_by(&grpc, StartPath::MultiOperation, start).await,
        Err(TOO_LARGE.to_owned())
    );

    // A running workflow.
    assert_eq!(
        start_by(&grpc, StartPath::Start, start_request("running")).await,
        Ok(())
    );
    // A conflict policy that does not use it: the start is checked first.
    assert_eq!(
        start_by(&grpc, StartPath::MultiOperation, oversized("running")).await,
        Err(TOO_LARGE.to_owned())
    );
    // USE_EXISTING: the update is applied, the start unchecked. A frontend
    // fault of the update's: history never sees the call, so the start is
    // aborted whether or not it would have started a run.
    let call = |mut start: workflowservice::StartWorkflowExecutionRequest, meta: bool| {
        let grpc = &grpc;
        start.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
        let workflow_id = start.workflow_id.clone();
        async move {
            grpc.execute_multi_operation(Request::new(
                workflowservice::ExecuteMultiOperationRequest {
                    namespace: "default".into(),
                    operations: vec![
                        Operation {
                            operation: Some(operation::Operation::StartWorkflow(start)),
                        },
                        Operation {
                            operation: Some(operation::Operation::UpdateWorkflow(
                                workflowservice::UpdateWorkflowExecutionRequest {
                                    namespace: "default".into(),
                                    workflow_execution: Some(WorkflowExecution {
                                        workflow_id,
                                        run_id: String::new(),
                                    }),
                                    wait_policy: Some(update::WaitPolicy {
                                        lifecycle_stage:
                                            enums::UpdateWorkflowExecutionLifecycleStage::Accepted
                                                as i32,
                                    }),
                                    request: Some(update::Request {
                                        meta: meta.then(|| update::Meta {
                                            update_id: "update".into(),
                                            identity: "client".into(),
                                        }),
                                        input: Some(update::Input {
                                            header: None,
                                            name: "update".into(),
                                            args: None,
                                        }),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                },
            ))
            .await
        }
    };
    let applied = call(oversized("running"), true)
        .await
        .expect("the update is applied to the running workflow")
        .into_inner();
    let Some(workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(
        started,
    )) = applied.responses[0].response.clone()
    else {
        panic!("the first response is the start's");
    };
    assert!(!started.started);
    assert_eq!(
        multi_operation_start_error(&call(oversized("new-run"), true).await.unwrap_err()),
        TOO_LARGE
    );
    for workflow_id in ["new-run", "running"] {
        let status = call(oversized(workflow_id), false)
            .await
            .expect_err("the composition is refused");
        let details = RpcStatus::decode(status.details()).unwrap();
        let failure = tokeira_proto::public::temporal::api::errordetails::v1::MultiOperationExecutionFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
        assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
        assert_eq!(failure.statuses[0].message, "Operation was aborted.");
        assert_eq!(failure.statuses[1].code, Code::InvalidArgument as i32);
        assert_eq!(
            failure.statuses[1].message,
            "Update meta is not set on request."
        );
    }
}

#[tokio::test(start_paused = true)]
async fn multi_operation_accepts_start_continuation_fields_under_the_usual_id_policies() {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::update::v1 as update;
    use workflowservice::execute_multi_operation_request::{Operation, operation};

    let grpc = grpc_with_registered_attributes().await;
    let with_continuation = |workflow_id: &str, policy: enums::WorkflowIdConflictPolicy| {
        let mut start = start_request(workflow_id);
        start.continued_failure = Some(Failure::default());
        start.last_completion_result = Some(Payloads::default());
        start.workflow_id_conflict_policy = policy as i32;
        start
    };
    let call = |start: workflowservice::StartWorkflowExecutionRequest, update_id: &str| {
        let grpc = &grpc;
        let workflow_id = start.workflow_id.clone();
        let update_id = update_id.to_owned();
        async move {
            grpc.execute_multi_operation(Request::new(
                workflowservice::ExecuteMultiOperationRequest {
                    namespace: "default".into(),
                    operations: vec![
                        Operation {
                            operation: Some(operation::Operation::StartWorkflow(start)),
                        },
                        Operation {
                            operation: Some(operation::Operation::UpdateWorkflow(
                                workflowservice::UpdateWorkflowExecutionRequest {
                                    namespace: "default".into(),
                                    workflow_execution: Some(WorkflowExecution {
                                        workflow_id,
                                        run_id: String::new(),
                                    }),
                                    wait_policy: Some(update::WaitPolicy {
                                        lifecycle_stage:
                                            enums::UpdateWorkflowExecutionLifecycleStage::Accepted
                                                as i32,
                                    }),
                                    request: Some(update::Request {
                                        meta: Some(update::Meta {
                                            update_id,
                                            identity: "client".into(),
                                        }),
                                        input: Some(update::Input {
                                            header: None,
                                            name: "update".into(),
                                            args: None,
                                        }),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                },
            ))
            .await
        }
    };
    let status_of = |workflow_id: &str| {
        let grpc = &grpc;
        let workflow_id = workflow_id.to_owned();
        async move {
            grpc.describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: Some(WorkflowExecution {
                        workflow_id,
                        run_id: String::new(),
                    }),
                },
            ))
            .await
            .map(|response| {
                response
                    .into_inner()
                    .workflow_execution_info
                    .expect("workflow info")
                    .status
            })
            .map_err(|status| status.code())
        }
    };
    let unspecified = enums::WorkflowIdConflictPolicy::Unspecified;

    let mut both = with_continuation("absent", unspecified);
    both.input = Some(Payloads {
        payloads: vec![Payload {
            data: vec![b'x'; 2 * 1024 * 1024 + 1],
            ..Default::default()
        }],
    });
    assert_eq!(
        multi_operation_start_error(&call(both, "update").await.unwrap_err()),
        "Blob data size exceeds limit."
    );
    assert_eq!(status_of("absent").await, Err(Code::NotFound));

    // A running workflow, started with a known request ID.
    let mut running = start_request("running");
    running.request_id = "first-start".into();
    assert_eq!(start_by(&grpc, StartPath::Start, running).await, Ok(()));
    let running_status = enums::WorkflowExecutionStatus::Running as i32;

    let status = call(
        with_continuation("running", enums::WorkflowIdConflictPolicy::Fail),
        "update",
    )
    .await
    .unwrap_err();
    let details = RpcStatus::decode(status.details()).unwrap();
    let failure = tokeira_proto::public::temporal::api::errordetails::v1::MultiOperationExecutionFailure::decode(
        details.details[0].value.as_slice(),
    )
    .unwrap();
    assert_eq!(failure.statuses[0].code, Code::AlreadyExists as i32);
    assert!(
        failure.statuses[0]
            .message
            .starts_with("Workflow execution is already running."),
        "{}",
        failure.statuses[0].message
    );
    assert_eq!(failure.statuses[1].code, Code::Aborted as i32);

    // The attach paths are accepted, as without the field: USE_EXISTING, a
    // known update, and a start deduplicated by its request ID.
    let started = |response: tonic::Response<workflowservice::ExecuteMultiOperationResponse>| {
        match response.into_inner().responses[0].response.clone() {
            Some(
                workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(
                    start,
                ),
            ) => start.started,
            _ => panic!("the first response is the start's"),
        }
    };
    let created = call(with_continuation("new", unspecified), "update")
        .await
        .unwrap();
    assert!(started(created));
    assert_eq!(status_of("new").await, Ok(running_status));
    let applied = call(
        with_continuation("running", enums::WorkflowIdConflictPolicy::UseExisting),
        "use-existing",
    )
    .await
    .expect("USE_EXISTING applies the update");
    assert!(!started(applied));
    let attached = call(
        with_continuation("running", enums::WorkflowIdConflictPolicy::Fail),
        "use-existing",
    )
    .await
    .expect("a known update is attached to");
    assert!(!started(attached));
    let mut deduplicated = with_continuation("running", enums::WorkflowIdConflictPolicy::Fail);
    deduplicated.request_id = "first-start".into();
    let applied = call(deduplicated, "deduplicated")
        .await
        .expect("a deduplicated start applies the update");
    assert!(!started(applied));
    assert_eq!(status_of("running").await, Ok(running_status));
}

/// UpdateWorkflowExecutionOptions in v1.32.0's order: the frontend's checks
/// of the mask's paths and of the priority; then history's: the workflow, a
/// closed workflow, the requested override whatever the mask names, and last
/// the merge's own fault
/// (service/frontend/workflow_handler.go:7076-7095;
/// service/history/api/updateworkflowoptions/api.go:36-92, 198-223
/// @ v1.32.0).
#[tokio::test]
async fn update_workflow_execution_options_checks_in_v1_32_0_order() {
    use tokeira_proto::public::temporal::api::workflow::v1 as workflow;

    const COMPLETED: &str = "workflow execution already completed";
    const OVERRIDE_FAULT: &str = "must provide version if override is pinned.";
    const MERGE_FAULT: &str =
        "error applying update_options: versioning_override fields must be updated together";
    let grpc = grpc_with_registered_attributes().await;
    let call = |workflow_id: &str, options: workflow::WorkflowExecutionOptions, paths: &[&str]| {
        let grpc = &grpc;
        let request = workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "default".into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.into(),
                run_id: String::new(),
            }),
            workflow_execution_options: Some(options),
            update_mask: Some(prost_types::FieldMask {
                paths: paths.iter().map(|path| (*path).to_owned()).collect(),
            }),
            identity: "client".into(),
        };
        async move {
            grpc.update_workflow_execution_options(Request::new(request))
                .await
                .map(|response| response.into_inner().workflow_execution_options)
                .map_err(|status| (status.code(), status.message().to_owned()))
        }
    };
    let bad_override = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Unspecified
                        as i32,
                    version: None,
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    };
    let bad_priority = || workflow::WorkflowExecutionOptions {
        priority: Some(Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..bad_override()
    };
    let invalid = |text: &str| Err((Code::InvalidArgument, text.to_owned()));
    let half = &["versioning_override.deployment"][..];

    assert_eq!(
        start_by(&grpc, StartPath::Start, start_request("options")).await,
        Ok(())
    );

    // The frontend's checks come before the workflow is looked for: the mask,
    // then the priority.
    for workflow_id in ["options", "missing"] {
        assert_eq!(
            call(workflow_id, bad_priority(), &["priority.priorityKey"]).await,
            invalid(
                "error parsing UpdateMask: proto: invalid path \"priority.priorityKey\" for \
                 message \"temporal.api.workflow.v1.WorkflowExecutionOptions\""
            )
        );
        assert_eq!(
            call(workflow_id, bad_priority(), half).await,
            invalid("priority key can't be negative")
        );
    }

    // A workflow that is not found, ahead of history's other checks.
    assert_eq!(
        call("missing", bad_override(), half)
            .await
            .map_err(|(code, _)| code),
        Err(Code::NotFound)
    );

    // A running workflow: the override, whatever the mask names, then the
    // merge's own fault.
    for paths in [half, &[], &["priority"]] {
        assert_eq!(
            call("options", bad_override(), paths).await,
            invalid(OVERRIDE_FAULT),
            "{paths:?}"
        );
    }
    assert_eq!(
        call("options", Default::default(), half).await,
        invalid(MERGE_FAULT)
    );

    let partial = &["time_skipping_config.enabled"][..];
    assert_eq!(
        call("options", Default::default(), partial).await,
        invalid(
            "error applying update_options: time_skipping_config doesn't support partial update"
        )
    );

    let auto_upgrade = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::AutoUpgrade(true)),
            ..Default::default()
        }),
        ..Default::default()
    };
    for path in [
        "versioning_override.auto_upgrade",
        "versioning_override.pinned",
        "versioning_override.pinned_version",
    ] {
        assert_eq!(
            call("options", auto_upgrade(), &[path]).await,
            invalid(
                "error applying update_options: versioning_override doesn't support partial updates"
            ),
            "{path}"
        );
    }
    for form in ["pinned", "one_time", "unknown_pin"] {
        let options = workflow::WorkflowExecutionOptions {
            versioning_override: Some(override_of(form)),
            ..Default::default()
        };
        for paths in [half, &["versioning_override.pinned"], &["priority"]] {
            assert_eq!(
                call("options", options.clone(), paths).await,
                Err((Code::FailedPrecondition, VERSION_NOT_IN_QUEUE.into()))
            );
        }
    }
    let implied = |behavior| workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior,
                    version: None,
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    };
    for paths in [
        &["priority"][..],
        &["versioning_override.pinned"],
        half,
        &["versioning_override"],
    ] {
        for behavior in [1, 42] {
            assert_eq!(call("options", implied(behavior), paths).await, Err((Code::FailedPrecondition,
                "must specify a specific pinned override version because workflow with id options has behavior Unspecified and is not yet pinned to any version".into())));
        }
    }
    // The path the merge uses changes the override.
    let changed = call("options", auto_upgrade(), &["versioning_override"])
        .await
        .unwrap()
        .unwrap();
    assert!(changed.versioning_override.is_some());
    assert_eq!(call("options", implied(42), &["priority"]).await, Err((Code::FailedPrecondition,
        "must specify a specific pinned override version because workflow with id options has behavior AutoUpgrade and is not yet pinned to any version".into())));

    // A closed workflow, ahead of the override and the merge, and for a mask
    // that names nothing.
    grpc.terminate_workflow_execution(Request::new(
        workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "options".into(),
                run_id: String::new(),
            }),
            reason: "closed".into(),
            identity: "client".into(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    for (options, paths) in [
        (bad_override(), half),
        (Default::default(), half),
        (Default::default(), partial),
        (Default::default(), &[][..]),
        (auto_upgrade(), &["versioning_override"][..]),
    ] {
        assert_eq!(
            call("options", options, paths).await,
            Err((Code::NotFound, COMPLETED.to_owned())),
            "{paths:?}"
        );
    }
}

const START_PATHS: [StartPath; 3] = [
    StartPath::Start,
    StartPath::SignalWithStart,
    StartPath::MultiOperation,
];

/// Send `start` down `path`. The error is the start's own: for
/// ExecuteMultiOperation, the start operation's status, with the update aborted.
async fn start_by(
    grpc: &WorkflowServiceGrpc,
    path: StartPath,
    start: workflowservice::StartWorkflowExecutionRequest,
) -> Result<(), String> {
    match path {
        StartPath::Start => grpc
            .start_workflow_execution(Request::new(start))
            .await
            .map(|_| ())
            .map_err(refused),
        StartPath::SignalWithStart => grpc
            .signal_with_start_workflow_execution(Request::new(
                workflowservice::SignalWithStartWorkflowExecutionRequest {
                    namespace: start.namespace,
                    workflow_id: start.workflow_id,
                    workflow_type: start.workflow_type,
                    task_queue: start.task_queue,
                    signal_name: "signal".into(),
                    search_attributes: start.search_attributes,
                    priority: start.priority,
                    input: start.input,
                    workflow_id_reuse_policy: start.workflow_id_reuse_policy,
                    workflow_id_conflict_policy: start.workflow_id_conflict_policy,
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ())
            .map_err(refused),
        StartPath::MultiOperation => {
            use tokeira_proto::public::temporal::api::update::v1 as update;
            use workflowservice::execute_multi_operation_request::{Operation, operation};
            let workflow_id = start.workflow_id.clone();
            let request = workflowservice::ExecuteMultiOperationRequest {
                namespace: "default".into(),
                operations: vec![
                    Operation {
                        operation: Some(operation::Operation::StartWorkflow(start)),
                    },
                    Operation {
                        operation: Some(operation::Operation::UpdateWorkflow(
                            workflowservice::UpdateWorkflowExecutionRequest {
                                namespace: "default".into(),
                                workflow_execution: Some(WorkflowExecution {
                                    workflow_id,
                                    run_id: String::new(),
                                }),
                                // Return once the update is admitted, so an
                                // accepted start needs no worker.
                                wait_policy: Some(update::WaitPolicy {
                                    lifecycle_stage:
                                        enums::UpdateWorkflowExecutionLifecycleStage::Accepted
                                            as i32,
                                }),
                                request: Some(update::Request {
                                    meta: Some(update::Meta {
                                        update_id: "update".into(),
                                        identity: "client".into(),
                                    }),
                                    input: Some(update::Input {
                                        header: None,
                                        name: "update".into(),
                                        args: None,
                                    }),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            },
                        )),
                    },
                ],
                ..Default::default()
            };
            match grpc.execute_multi_operation(Request::new(request)).await {
                Ok(_) => Ok(()),
                Err(status) => Err(multi_operation_start_error(&status)),
            }
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// The start operation's error in a failed ExecuteMultiOperation, checking
/// that the update operation was aborted.
fn multi_operation_start_error(status: &tonic::Status) -> String {
    use prost::Message as _;
    assert_eq!(status.message(), "Update-with-Start could not be executed.");
    assert_eq!(status.code(), Code::InvalidArgument);
    let details = RpcStatus::decode(status.details()).unwrap();
    let failure =
        tokeira_proto::public::temporal::api::errordetails::v1::MultiOperationExecutionFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
    assert_eq!(failure.statuses.len(), 2);
    assert_eq!(failure.statuses[0].code, Code::InvalidArgument as i32);
    assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
    assert_eq!(failure.statuses[1].message, "Operation was aborted.");
    failure.statuses[0].message.clone()
}

/// Every start path checks its search attributes against the namespace's
/// registered attributes (service/frontend/workflow_handler.go:667-676, 862,
/// 2355; chasm/lib/workflow/validator.go:126-146, 210-214;
/// common/searchattribute/validator.go:79-232;
/// common/searchattribute/mapper.go:185-219 @ v1.32.0).
#[tokio::test]
async fn a_starts_search_attributes_are_checked_against_the_registry() {
    let refusals: Vec<(Vec<(&str, Payload)>, &str)> = vec![
        (
            vec![("CustomKeyword", typed(r#""a\u0000b""#, "Text"))],
            "invalid value for search attribute CustomKeyword of type Keyword: value must not contain the NUL character (U+0000).",
        ),
        (
            vec![(
                "CustomList",
                typed(r#"["first","a\u0000b"]"#, "KeywordList"),
            )],
            "invalid value for search attribute CustomList of type KeywordList: value must not contain the NUL character (U+0000).",
        ),
        (
            vec![("bad\0name", typed(r#""ok""#, "Keyword"))],
            "Namespace default has no mapping defined for search attribute bad\0name",
        ),
        (
            vec![("Unregistered", typed("\"a\"", "Keyword"))],
            "Namespace default has no mapping defined for search attribute Unregistered",
        ),
        (
            vec![("WorkflowId", typed("\"a\"", "Keyword"))],
            "WorkflowId attribute can't be set in SearchAttributes",
        ),
        (
            vec![("TemporalWorkerDeployment", typed("\"a\"", "Keyword"))],
            "TemporalWorkerDeployment attribute can't be set in SearchAttributes",
        ),
        (
            vec![("CustomInt", typed("\"seven\"", "Int"))],
            "invalid value for search attribute CustomInt of type Int: seven",
        ),
        // The registered type decides, not the payload's own.
        (
            vec![("CustomKeyword", typed("7", "Int"))],
            "invalid value for search attribute CustomKeyword of type Keyword: 7",
        ),
        // A single string is not a list.
        (
            vec![("CustomList", typed("\"a\"", "KeywordList"))],
            "invalid value for search attribute CustomList of type KeywordList: a",
        ),
        // Several values for a scalar type.
        (
            vec![("CustomKeyword", typed("[\"a\",\"b\"]", "Keyword"))],
            "invalid value for search attribute CustomKeyword of type Keyword: [a b]",
        ),
    ];
    let grpc = grpc_with_registered_attributes().await;
    for path in START_PATHS {
        for (fields, text) in &refusals {
            let mut start = start_request("refused");
            start.search_attributes = attributes(fields);
            assert_eq!(
                start_by(&grpc, path, start).await,
                Err((*text).to_owned()),
                "{path:?}"
            );
        }
    }

    // Accepted: values of the registered types, a nil value, and a one-value
    // list for a scalar type. An accepted ExecuteMultiOperation would wait on
    // a worker for its update, so the two other paths stand for all three:
    // they share the check.
    for (index, path) in [StartPath::Start, StartPath::SignalWithStart]
        .into_iter()
        .enumerate()
    {
        let mut start = start_request(&format!("accepted-{index}"));
        start.search_attributes = attributes(&[
            ("CustomKeyword", typed("\"a\"", "Keyword")),
            ("CustomInt", typed("7", "Int")),
            ("CustomList", typed("[\"a\",\"b\"]", "KeywordList")),
        ]);
        assert_eq!(start_by(&grpc, path, start).await, Ok(()), "{path:?}");

        let mut start = start_request(&format!("accepted-nil-{index}"));
        start.search_attributes = attributes(&[("CustomInt", nil())]);
        assert_eq!(start_by(&grpc, path, start).await, Ok(()), "{path:?}");

        let mut start = start_request(&format!("accepted-list-{index}"));
        start.search_attributes = attributes(&[("CustomKeyword", typed("[\"a\"]", "Keyword"))]);
        assert_eq!(start_by(&grpc, path, start).await, Ok(()), "{path:?}");
    }
}

/// ExecuteMultiOperation converts each operation on its own and reports every
/// operation's fault: a start's search attribute fault stands beside the
/// update's, and the two workflow IDs are compared only when both converted
/// (`convertToHistoryMultiOperationRequest`,
/// service/frontend/workflow_handler.go:806-844 @ v1.32.0).
#[tokio::test]
async fn a_multi_operation_reports_the_starts_search_attribute_fault_beside_the_updates() {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::update::v1 as update;
    use workflowservice::execute_multi_operation_request::{Operation, operation};

    const UNREGISTERED: &str =
        "Namespace default has no mapping defined for search attribute Unregistered";
    const META_NOT_SET: &str = "Update meta is not set on request.";
    const ABORTED: &str = "Operation was aborted.";
    let grpc = grpc_with_registered_attributes().await;
    let unregistered = || attributes(&[("Unregistered", typed("\"a\"", "Keyword"))]);
    let registered = || attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]);
    let update_of =
        |workflow_id: &str, meta: bool| workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.into(),
                run_id: String::new(),
            }),
            request: Some(update::Request {
                meta: meta.then(|| update::Meta {
                    update_id: "update".into(),
                    identity: "client".into(),
                }),
                input: Some(update::Input {
                    header: None,
                    name: "update".into(),
                    args: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
    let statuses = |start: workflowservice::StartWorkflowExecutionRequest,
                    update: workflowservice::UpdateWorkflowExecutionRequest| {
        let grpc = &grpc;
        async move {
            let status = grpc
                .execute_multi_operation(Request::new(
                    workflowservice::ExecuteMultiOperationRequest {
                        namespace: "default".into(),
                        operations: vec![
                            Operation {
                                operation: Some(operation::Operation::StartWorkflow(start)),
                            },
                            Operation {
                                operation: Some(operation::Operation::UpdateWorkflow(update)),
                            },
                        ],
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("the composition is refused");
            assert_eq!(status.message(), "Update-with-Start could not be executed.");
            assert_eq!(status.code(), Code::InvalidArgument);
            let details = RpcStatus::decode(status.details()).unwrap();
            let failure = tokeira_proto::public::temporal::api::errordetails::v1::MultiOperationExecutionFailure::decode(
                details.details[0].value.as_slice(),
            )
            .unwrap();
            let [start, update] = failure.statuses.try_into().expect("two statuses");
            ((start.code, start.message), (update.code, update.message))
        }
    };
    let invalid = |text: &str| (Code::InvalidArgument as i32, text.to_owned());
    let aborted = || (Code::Aborted as i32, ABORTED.to_owned());

    // Both operations at fault.
    let mut start = start_request("pair");
    start.search_attributes = unregistered();
    assert_eq!(
        statuses(start, update_of("pair", false)).await,
        (invalid(UNREGISTERED), invalid(META_NOT_SET))
    );

    // Sound search attributes: only the update is at fault.
    let mut start = start_request("pair");
    start.search_attributes = registered();
    assert_eq!(
        statuses(start, update_of("pair", false)).await,
        (aborted(), invalid(META_NOT_SET))
    );

    // A fault after the search attributes is the start's, behind them.
    let mut start = start_request("pair");
    start.search_attributes = registered();
    start.priority = Some(Priority {
        priority_key: -1,
        ..Default::default()
    });
    assert_eq!(
        statuses(start, update_of("pair", false)).await,
        (
            invalid("priority key can't be negative"),
            invalid(META_NOT_SET)
        )
    );

    // Different workflow IDs: the update's fault beside a clean start, and
    // aborted beside a start fault.
    let mut start = start_request("pair");
    start.search_attributes = registered();
    assert_eq!(
        statuses(start, update_of("another", true)).await,
        (
            aborted(),
            invalid("WorkflowId is not consistent with previous operation(s).")
        )
    );
    let mut start = start_request("pair");
    start.search_attributes = unregistered();
    assert_eq!(
        statuses(start, update_of("another", true)).await,
        (invalid(UNREGISTERED), aborted())
    );

    // Nothing was started by any of them.
    let status = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(WorkflowExecution {
                    workflow_id: "pair".into(),
                    run_id: String::new(),
                }),
            },
        ))
        .await
        .expect_err("no run exists");
    assert_eq!(status.code(), Code::NotFound);
}

/// The search attributes take their v1.32.0 place among a start's checks:
/// after the ID policies, before the priority and the input.
#[tokio::test]
async fn a_starts_search_attributes_are_checked_in_their_v1_31_0_place() {
    const UNREGISTERED: &str =
        "Namespace default has no mapping defined for search attribute Unregistered";
    let grpc = grpc_with_registered_attributes().await;
    let unregistered = || attributes(&[("Unregistered", typed("\"a\"", "Keyword"))]);
    let registered = || attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]);
    let bad_priority = || {
        Some(Priority {
            priority_key: -1,
            ..Default::default()
        })
    };

    for path in START_PATHS {
        // An earlier check answers first.
        let mut start = start_request("order");
        start.search_attributes = unregistered();
        start.workflow_id_reuse_policy = enums::WorkflowIdReusePolicy::RejectDuplicate as i32;
        start.workflow_id_conflict_policy =
            enums::WorkflowIdConflictPolicy::TerminateExisting as i32;
        let error = start_by(&grpc, path, start).await.unwrap_err();
        assert!(
            error.starts_with("Invalid WorkflowIDReusePolicy"),
            "{path:?}: {error}"
        );

        // The search attributes answer before a later check.
        let mut start = start_request("order");
        start.search_attributes = unregistered();
        start.priority = bad_priority();
        assert_eq!(
            start_by(&grpc, path, start).await,
            Err(UNREGISTERED.to_owned()),
            "{path:?}"
        );
        let mut start = start_request("order");
        start.search_attributes = unregistered();
        start.input = Some(Payloads {
            payloads: vec![Payload {
                data: vec![b'x'; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        });
        assert_eq!(
            start_by(&grpc, path, start).await,
            Err(UNREGISTERED.to_owned()),
            "{path:?}"
        );

        // With sound search attributes the later check answers.
        let mut start = start_request("order");
        start.search_attributes = registered();
        start.priority = bad_priority();
        assert_eq!(
            start_by(&grpc, path, start).await,
            Err("priority key can't be negative".to_owned()),
            "{path:?}"
        );
    }

    // Within the search attributes: an unregistered key, the key count, a
    // key's own fault, then the sizes.
    let many: Vec<(String, Payload)> = (0..=100)
        .map(|index| (format!("Unregistered{index:03}"), typed("\"a\"", "Keyword")))
        .collect();
    let mut start = start_request("order");
    start.search_attributes = Some(SearchAttributes {
        indexed_fields: many.into_iter().collect(),
    });
    assert_eq!(
        start_by(&grpc, StartPath::Start, start).await,
        Err(
            "Namespace default has no mapping defined for search attribute Unregistered000"
                .to_owned()
        )
    );
    let mut start = start_request("order");
    let oversized = format!("\"{}\"", "x".repeat(3000));
    start.search_attributes = attributes(&[
        ("CustomInt", typed("\"seven\"", "Int")),
        ("CustomKeyword", typed(&oversized, "Keyword")),
    ]);
    assert_eq!(
        start_by(&grpc, StartPath::Start, start).await,
        Err("invalid value for search attribute CustomInt of type Int: seven".to_owned())
    );
    let mut start = start_request("order");
    start.search_attributes = attributes(&[("CustomKeyword", typed(&oversized, "Keyword"))]);
    assert_eq!(
        start_by(&grpc, StartPath::Start, start).await,
        Err("search attribute CustomKeyword value size 3002 exceeds size limit 2048".to_owned())
    );
}

/// A service without a registry refuses no custom key and checks no custom
/// attribute's type; the checks that need no registry still apply.
#[tokio::test]
async fn a_service_without_a_registry_still_refuses_reserved_keys() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    for path in START_PATHS {
        let mut start = start_request("reserved");
        start.search_attributes = attributes(&[("RunId", typed("\"a\"", "Keyword"))]);
        assert_eq!(
            start_by(&grpc, path, start).await,
            Err("RunId attribute can't be set in SearchAttributes".to_owned()),
            "{path:?}"
        );
    }
    let mut start = start_request("anything");
    start.search_attributes = attributes(&[("Anything", typed("\"a\"", "Keyword"))]);
    assert_eq!(start_by(&grpc, StartPath::Start, start).await, Ok(()));
}

async fn describe_run(
    grpc: &WorkflowServiceGrpc,
    workflow_id: &str,
) -> Result<(String, i32), Code> {
    grpc.describe_workflow_execution(Request::new(
        workflowservice::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: workflow_id.into(),
                run_id: String::new(),
            }),
        },
    ))
    .await
    .map(|response| {
        let info = response
            .into_inner()
            .workflow_execution_info
            .expect("workflow info");
        (info.execution.expect("execution").run_id, info.status)
    })
    .map_err(|status| status.code())
}

async fn terminate(grpc: &WorkflowServiceGrpc, workflow_id: &str) {
    grpc.terminate_workflow_execution(Request::new(
        workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.into(),
                run_id: String::new(),
            }),
            ..Default::default()
        },
    ))
    .await
    .expect("terminated");
}

const RUNNING: i32 = enums::WorkflowExecutionStatus::Running as i32;

#[tokio::test]
async fn start_continuation_fields_preserve_id_and_blob_checks() {
    type Start = workflowservice::StartWorkflowExecutionRequest;
    type Apply = fn(&mut Start);
    let fields: [(&str, Apply); 2] = [
        ("continued_failure", |start| {
            start.continued_failure = Some(Failure::default());
        }),
        ("last_completion_result", |start| {
            start.last_completion_result = Some(Payloads::default());
        }),
    ];

    for (field, apply) in fields {
        let grpc = grpc_with_registered_attributes().await;
        let request = |workflow_id: &str,
                       conflict: enums::WorkflowIdConflictPolicy,
                       reuse: enums::WorkflowIdReusePolicy,
                       request_id: &str| {
            let mut start = start_request(workflow_id);
            apply(&mut start);
            start.workflow_id_conflict_policy = conflict as i32;
            start.workflow_id_reuse_policy = reuse as i32;
            start.request_id = request_id.into();
            start
        };
        let conflict_unspecified = enums::WorkflowIdConflictPolicy::Unspecified;
        let reuse_unspecified = enums::WorkflowIdReusePolicy::Unspecified;
        let send = |start: Start| {
            let grpc = &grpc;
            async move {
                grpc.start_workflow_execution(Request::new(start))
                    .await
                    .map(tonic::Response::into_inner)
            }
        };

        assert!(
            send(request("new", conflict_unspecified, reuse_unspecified, ""))
                .await
                .unwrap()
                .started
        );

        let mut both = request("absent", conflict_unspecified, reuse_unspecified, "");
        both.input = Some(Payloads {
            payloads: vec![Payload {
                data: vec![b'x'; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        });
        assert_eq!(
            refused(send(both).await.expect_err(field)),
            "Blob data size exceeds limit.",
            "{field}"
        );

        // A running workflow, started with a known request ID.
        let mut running = start_request("running");
        running.request_id = "first-start".into();
        let first = send(running).await.expect("started");
        assert!(first.started);
        let untouched = Ok((first.run_id.clone(), RUNNING));

        // USE_EXISTING: the running workflow's run, no refusal.
        let used = send(request(
            "running",
            enums::WorkflowIdConflictPolicy::UseExisting,
            reuse_unspecified,
            "",
        ))
        .await
        .unwrap_or_else(|status| panic!("{field}: USE_EXISTING is accepted: {status:?}"));
        assert!(!used.started, "{field}");
        assert_eq!(used.run_id, first.run_id, "{field}");

        // The request ID the run was started with: the same run, no refusal.
        let deduplicated = send(request(
            "running",
            conflict_unspecified,
            reuse_unspecified,
            "first-start",
        ))
        .await
        .unwrap_or_else(|status| panic!("{field}: a repeated start is accepted: {status:?}"));
        assert_eq!(deduplicated.run_id, first.run_id, "{field}");

        // FAIL: the conflict policy's answer.
        for conflict in [conflict_unspecified, enums::WorkflowIdConflictPolicy::Fail] {
            let status = send(request("running", conflict, reuse_unspecified, ""))
                .await
                .expect_err(field);
            assert_eq!(status.code(), Code::AlreadyExists, "{field}: {status:?}");
            assert!(
                status
                    .message()
                    .starts_with("Workflow execution is already running."),
                "{field}: {}",
                status.message()
            );
        }

        assert_eq!(describe_run(&grpc, "running").await, untouched, "{field}");
        let replacement = send(request(
            "running",
            enums::WorkflowIdConflictPolicy::TerminateExisting,
            reuse_unspecified,
            "",
        ))
        .await
        .unwrap();
        assert!(replacement.started);
        assert_ne!(replacement.run_id, first.run_id);
        terminate(&grpc, "running").await;
        let status = send(request(
            "running",
            conflict_unspecified,
            enums::WorkflowIdReusePolicy::RejectDuplicate,
            "",
        ))
        .await
        .expect_err(field);
        assert_eq!(status.code(), Code::AlreadyExists, "{field}: {status:?}");
        let fresh = send(request(
            "running",
            conflict_unspecified,
            enums::WorkflowIdReusePolicy::AllowDuplicate,
            "",
        ))
        .await
        .unwrap();
        assert!(fresh.started);
        assert_ne!(fresh.run_id, replacement.run_id);
    }
}

#[tokio::test]
async fn time_skipping_is_refused_before_start_or_signal_even_on_an_open_run() {
    let grpc = grpc_with_registered_attributes().await;
    let mut signal = workflowservice::SignalWithStartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "running".into(),
        workflow_type: start_request("running").workflow_type,
        task_queue: queue(),
        signal_name: "signal".into(),
        ..Default::default()
    };
    let first = grpc
        .signal_with_start_workflow_execution(Request::new(signal.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(first.started);

    let mut start = start_request("running");
    start.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
    start.time_skipping_config = Some(Default::default());
    signal.time_skipping_config = Some(Default::default());
    for (search, code, message) in [
        (None, Code::Unimplemented, TIME_SKIPPING),
        (
            attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]),
            Code::Unimplemented,
            TIME_SKIPPING,
        ),
        (
            attributes(&[("Unregistered", typed("\"a\"", "Keyword"))]),
            Code::InvalidArgument,
            "Namespace default has no mapping defined for search attribute Unregistered",
        ),
    ] {
        start.search_attributes = search.clone();
        signal.search_attributes = search;
        for status in [
            grpc.start_workflow_execution(Request::new(start.clone()))
                .await
                .unwrap_err(),
            grpc.signal_with_start_workflow_execution(Request::new(signal.clone()))
                .await
                .unwrap_err(),
        ] {
            assert_eq!(status.code(), code);
            assert_eq!(status.message(), message);
        }
        let status = multi_operation(
            &grpc,
            start.clone(),
            update_request(
                "running",
                enums::UpdateWorkflowExecutionLifecycleStage::Completed,
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");
        let legs = multi_operation_statuses(&status);
        assert_eq!(legs.len(), 2);
        assert_eq!(legs[0].0, code as i32);
        assert_eq!(legs[0].1, message);
        assert_eq!(legs[1].0, Code::Aborted as i32);
        assert_eq!(legs[1].1, "Operation was aborted.");
    }
    assert_eq!(
        describe_run(&grpc, "running").await,
        Ok((first.run_id, RUNNING))
    );
}

#[tokio::test]
async fn time_skipping_preserves_multi_operation_namespace_and_both_faults() {
    let grpc = grpc_with_registered_attributes().await;
    let mut start = start_request("workflow");
    start.time_skipping_config = Some(Default::default());
    start.request_eager_execution = true;
    start.search_attributes = attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]);
    let mut update = update_request(
        "workflow",
        enums::UpdateWorkflowExecutionLifecycleStage::Completed,
    );
    update.request.as_mut().unwrap().meta = None;
    let status = multi_operation(&grpc, start.clone(), update.clone())
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unimplemented);
    let statuses = multi_operation_statuses(&status);
    assert_eq!(statuses[0].0, Code::Unimplemented as i32);
    assert_eq!(statuses[0].1, TIME_SKIPPING);
    assert_eq!(statuses[1].0, Code::InvalidArgument as i32);
    assert_eq!(statuses[1].1, "Update meta is not set on request.");

    start.search_attributes = None;
    let status = grpc
        .execute_multi_operation(Request::new(
            workflowservice::ExecuteMultiOperationRequest {
                namespace: "missing".into(),
                operations: vec![
                    MultiOperationItem {
                        operation: Some(MultiOperationLeg::StartWorkflow(start)),
                    },
                    MultiOperationItem {
                        operation: Some(MultiOperationLeg::UpdateWorkflow(update)),
                    },
                ],
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "Namespace missing is not found.");
}

fn options_batch(
    namespace: &str,
    reset: bool,
    configured: bool,
) -> workflowservice::StartBatchOperationRequest {
    let options = Some(WorkflowExecutionOptions {
        time_skipping_config: configured.then(Default::default),
        ..Default::default()
    });
    let mask = Some(prost_types::FieldMask {
        paths: vec!["bad_path".into()],
    });
    let operation = if reset {
        BatchOperation::ResetOperation(proto_batch::BatchOperationReset {
            options: Some(ResetOptions {
                target: Some(Target::FirstWorkflowTask(())),
                ..Default::default()
            }),
            post_reset_operations: vec![PostResetOperation {
                variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(
                    post_reset_operation::UpdateWorkflowOptions {
                        workflow_execution_options: options,
                        update_mask: mask,
                    },
                )),
            }],
            ..Default::default()
        })
    } else {
        BatchOperation::UpdateWorkflowOptionsOperation(
            proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
                workflow_execution_options: options,
                update_mask: mask,
                ..Default::default()
            },
        )
    };
    workflowservice::StartBatchOperationRequest {
        namespace: namespace.into(),
        job_id: "batch".into(),
        reason: "options".into(),
        visibility_query: "WorkflowType = 'type'".into(),
        operation: Some(operation),
        ..Default::default()
    }
}

#[tokio::test]
async fn namespace_admission_precedes_malformed_requests() {
    for allow in [false, true] {
        let probe = Arc::new(AdmissionProbe::default());
        let grpc = probe.service(allow);
        for namespace in ["default", "missing", "deleted", ""] {
            let check = |method, status: tonic::Status, request_error| {
                probe.assert_call(method, namespace, allow);
                let expected = match namespace {
                    _ if !allow => (Code::PermissionDenied, "Request unauthorized."),
                    "missing" => (Code::NotFound, "Namespace missing is not found."),
                    "deleted" => (
                        Code::FailedPrecondition,
                        "Namespace has invalid state: Deleted. Must be Registered or Deprecated.",
                    ),
                    "" => (Code::InvalidArgument, "Namespace is empty."),
                    _ => (Code::InvalidArgument, request_error),
                };
                assert_eq!(
                    (status.code(), status.message()),
                    expected,
                    "{method} in {namespace}"
                );
            };

            let poll = workflowservice::PollWorkflowExecutionTimeSkippingRequest {
                namespace: namespace.into(),
                ..Default::default()
            };
            check(
                "PollWorkflowExecutionTimeSkipping",
                grpc.poll_workflow_execution_time_skipping(Request::new(poll))
                    .await
                    .unwrap_err(),
                "Execution is not set on request.",
            );
            let multi = workflowservice::ExecuteMultiOperationRequest {
                namespace: namespace.into(),
                ..Default::default()
            };
            check(
                "ExecuteMultiOperation",
                grpc.execute_multi_operation(Request::new(multi))
                    .await
                    .unwrap_err(),
                "Operations have to be exactly [Start, Update].",
            );
            for reset in [false, true] {
                for configured in [false, true] {
                    let mut batch = options_batch(namespace, reset, configured);
                    batch.job_id.clear();
                    check(
                        "StartBatchOperation",
                        grpc.start_batch_operation(Request::new(batch))
                            .await
                            .unwrap_err(),
                        "JobId is not set on request.",
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn batch_time_skipping_follows_namespace_and_precedes_target_checks() {
    for allow in [false, true] {
        let probe = Arc::new(AdmissionProbe::default());
        let grpc = probe.service(allow);
        for namespace in ["default", "missing"] {
            for reset in [false, true] {
                let batch = options_batch(namespace, reset, true);
                let status = grpc
                    .start_batch_operation(Request::new(batch))
                    .await
                    .unwrap_err();
                probe.assert_call("StartBatchOperation", namespace, allow);
                let expected = if !allow {
                    (Code::PermissionDenied, "Request unauthorized.")
                } else if namespace == "missing" {
                    (Code::NotFound, "Namespace missing is not found.")
                } else {
                    (Code::Unimplemented, TIME_SKIPPING)
                };
                assert_eq!((status.code(), status.message()), expected);
            }
        }
    }
}

#[tokio::test]
async fn batch_without_time_skipping_reuses_admission_for_dispatch() {
    let probe = Arc::new(AdmissionProbe::default());
    let grpc = probe.service(true);
    grpc.start_batch_operation(Request::new(options_batch("default", false, false)))
        .await
        .unwrap();
    probe.assert_call("StartBatchOperation", "default", true);
}

#[tokio::test]
async fn time_skipping_multi_operation_authorizes_the_outer_call_once() {
    for allow in [false, true] {
        let probe = Arc::new(AdmissionProbe::default());
        let grpc = probe.service(allow);
        for namespace in ["default", "missing"] {
            let mut start = start_request("workflow");
            start.time_skipping_config = Some(Default::default());
            let update = update_request(
                "workflow",
                enums::UpdateWorkflowExecutionLifecycleStage::Completed,
            );
            let request = workflowservice::ExecuteMultiOperationRequest {
                namespace: namespace.into(),
                operations: vec![
                    MultiOperationItem {
                        operation: Some(MultiOperationLeg::StartWorkflow(start)),
                    },
                    MultiOperationItem {
                        operation: Some(MultiOperationLeg::UpdateWorkflow(update)),
                    },
                ],
                ..Default::default()
            };
            let status = grpc
                .execute_multi_operation(Request::new(request))
                .await
                .unwrap_err();
            probe.assert_call("ExecuteMultiOperation", namespace, allow);
            if !allow {
                assert_eq!(
                    (status.code(), status.message()),
                    (Code::PermissionDenied, "Request unauthorized.")
                );
            } else if namespace == "missing" {
                assert_eq!(
                    (status.code(), status.message()),
                    (Code::NotFound, "Namespace missing is not found.")
                );
            } else {
                assert_eq!(status.code(), Code::Unimplemented);
                let legs = multi_operation_statuses(&status);
                assert_eq!(legs[0].1, TIME_SKIPPING);
                assert_eq!(legs[1].0, Code::Aborted as i32);
            }
        }
    }
}

#[tokio::test]
async fn multi_operation_reuses_admission_when_search_attributes_need_checking() {
    let probe = Arc::new(AdmissionProbe::default());
    let grpc = probe.service(true);
    for configured in [false, true] {
        for valid_update in [false, true] {
            let mut start = start_request("workflow");
            start.time_skipping_config = configured.then(Default::default);
            start.search_attributes = attributes(&[("WorkflowId", typed("\"a\"", "Keyword"))]);
            let mut update = update_request(
                "workflow",
                enums::UpdateWorkflowExecutionLifecycleStage::Completed,
            );
            if !valid_update {
                update.request.as_mut().unwrap().meta = None;
            }
            let status = multi_operation(&grpc, start, update).await.unwrap_err();
            probe.assert_call("ExecuteMultiOperation", "default", true);
            let legs = multi_operation_statuses(&status);
            assert_eq!(
                legs[0].1,
                "WorkflowId attribute can't be set in SearchAttributes"
            );
            assert_eq!(
                legs[1].0,
                if valid_update {
                    Code::Aborted
                } else {
                    Code::InvalidArgument
                } as i32
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-gated-surfaces, Property 2: admission precedes execution and the gate
    #[test]
    fn time_skipping_poll_checks_namespace_then_execution_then_gate(
        present in prop::bool::weighted(0.85),
        workflow_id in prop_oneof![1 => Just(String::new()), 4 => "[a-z]{1,12}"],
        run_id in prop_oneof![Just(String::new()), Just("invalid".into()), any::<u128>().prop_map(|id| uuid::Uuid::from_u128(id).to_string())],
        namespace in prop::sample::select(vec!["", "missing", "default"]),
        fast_forward_id in prop_oneof![Just(String::new()), Just(" ".into()), any::<String>()],
    ) {
        let expected = if namespace.is_empty() {
            (Code::InvalidArgument, "Namespace is empty.")
        } else if namespace == "missing" {
            (Code::NotFound, "Namespace missing is not found.")
        } else if !present {
            (Code::InvalidArgument, "Execution is not set on request.")
        } else if workflow_id.is_empty() {
            (Code::InvalidArgument, "WorkflowId is not set on request.")
        } else if run_id == "invalid" {
            (Code::InvalidArgument, "Invalid RunId.")
        } else {
            (Code::Unimplemented, TIME_SKIPPING)
        };
        let request = workflowservice::PollWorkflowExecutionTimeSkippingRequest {
            namespace: namespace.into(),
            workflow_execution: present.then_some(WorkflowExecution { workflow_id, run_id }),
            fast_forward_id,
        };
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for allow in [false, true] {
            let probe = Arc::new(AdmissionProbe::default());
            let status = runtime.block_on(async {
                probe.service(allow)
                    .poll_workflow_execution_time_skipping(Request::new(request.clone())).await.unwrap_err()
            });
            probe.assert_call("PollWorkflowExecutionTimeSkipping", namespace, allow);
            let answer = if allow { expected } else { (Code::PermissionDenied, "Request unauthorized.") };
            prop_assert_eq!((status.code(), status.message()), answer);
        }
    }
}

const ADMITTED_NOT_SUPPORTED: &str = "UpdateWorkflowExecution issued asynchronously and waiting on update admitted is not supported.";

fn update_request(
    workflow_id: &str,
    stage: enums::UpdateWorkflowExecutionLifecycleStage,
) -> workflowservice::UpdateWorkflowExecutionRequest {
    use tokeira_proto::public::temporal::api::update::v1 as update;
    workflowservice::UpdateWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: workflow_id.into(),
            run_id: String::new(),
        }),
        wait_policy: Some(update::WaitPolicy {
            lifecycle_stage: stage as i32,
        }),
        request: Some(update::Request {
            meta: Some(update::Meta {
                update_id: "update".into(),
                identity: "client".into(),
            }),
            input: Some(update::Input {
                header: None,
                name: "update".into(),
                args: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn multi_operation_statuses(status: &tonic::Status) -> Vec<(i32, String, Vec<String>)> {
    use prost::Message as _;
    let details = RpcStatus::decode(status.details()).unwrap();
    let failure =
        tokeira_proto::public::temporal::api::errordetails::v1::MultiOperationExecutionFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
    failure
        .statuses
        .into_iter()
        .map(|status| {
            (
                status.code,
                status.message,
                status
                    .details
                    .into_iter()
                    .map(|detail| detail.type_url)
                    .collect(),
            )
        })
        .collect()
}

async fn multi_operation(
    grpc: &WorkflowServiceGrpc,
    start: workflowservice::StartWorkflowExecutionRequest,
    update: workflowservice::UpdateWorkflowExecutionRequest,
) -> Result<workflowservice::ExecuteMultiOperationResponse, tonic::Status> {
    use workflowservice::execute_multi_operation_request::{Operation, operation};
    grpc.execute_multi_operation(Request::new(
        workflowservice::ExecuteMultiOperationRequest {
            namespace: "default".into(),
            operations: vec![
                Operation {
                    operation: Some(operation::Operation::StartWorkflow(start)),
                },
                Operation {
                    operation: Some(operation::Operation::UpdateWorkflow(update)),
                },
            ],
            ..Default::default()
        },
    ))
    .await
    .map(tonic::Response::into_inner)
}

/// An Update-with-Start whose workflow's latest run is closed and records the
/// start's request ID as its start is deduplicated against that run and
/// starts nothing, leaving no run for the update: the start operation answers
/// v1.32.0's Unavailable and the update is aborted
/// (service/history/api/multioperation/api.go:27, 354-367;
/// service/history/api/startworkflow/api.go:338-359, 887-900;
/// service/frontend/workflow_handler.go:788-796 @ v1.32.0).
#[tokio::test]
async fn update_with_start_is_unavailable_where_a_closed_run_deduplicates_its_start() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let mut start = start_request("deduplicated");
    start.request_id = "the-start".into();
    grpc.start_workflow_execution(Request::new(start.clone()))
        .await
        .unwrap();
    terminate(&grpc, "deduplicated").await;
    let closed = describe_run(&grpc, "deduplicated").await;
    assert!(matches!(closed, Ok((_, status)) if status != RUNNING));

    let status = multi_operation(
        &grpc,
        start,
        update_request(
            "deduplicated",
            enums::UpdateWorkflowExecutionLifecycleStage::Completed,
        ),
    )
    .await
    .expect_err("nothing is started");
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(status.message(), "Update-with-Start could not be executed.");
    assert_eq!(
        multi_operation_statuses(&status),
        vec![
            (
                Code::Unavailable as i32,
                "Workflow was not started: StartDeduped".to_owned(),
                Vec::new(),
            ),
            (
                Code::Aborted as i32,
                "Operation was aborted.".to_owned(),
                vec![
                    "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
                        .to_owned()
                ],
            ),
        ]
    );
    assert_eq!(describe_run(&grpc, "deduplicated").await, closed);
}

/// A start whose request ID started the workflow's closed run meets history's
/// checks of the start before that run deduplicates it: their fault, the
/// pinned version's absence the last of them, is the start operation's error
/// in place of v1.32.0's Unavailable, and the update is aborted
/// (service/history/api/multioperation/api.go:183-233;
/// service/history/api/startworkflow/api.go:119-160, 324-382 @ v1.32.0).
#[tokio::test]
async fn update_with_start_checks_the_start_before_a_closed_run_deduplicates_it() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let mut start = start_request("checked");
    start.request_id = "the-start".into();
    grpc.start_workflow_execution(Request::new(start.clone()))
        .await
        .unwrap();
    terminate(&grpc, "checked").await;
    let closed = describe_run(&grpc, "checked").await;
    assert!(matches!(closed, Ok((_, status)) if status != RUNNING));

    let mut oversized = start.clone();
    oversized.input = Some(Payloads {
        payloads: vec![Payload {
            data: vec![b'x'; 2 * 1024 * 1024 + 1],
            ..Default::default()
        }],
    });
    let mut pinned = start;
    pinned.versioning_override = Some(override_of("pinned"));
    for (start, code, message) in [
        (
            oversized,
            Code::InvalidArgument,
            "Blob data size exceeds limit.",
        ),
        (pinned, Code::FailedPrecondition, VERSION_NOT_IN_QUEUE),
    ] {
        let status = multi_operation(
            &grpc,
            start,
            update_request(
                "checked",
                enums::UpdateWorkflowExecutionLifecycleStage::Completed,
            ),
        )
        .await
        .expect_err("the start is refused");
        assert_eq!(status.code(), code, "{status:?}");
        assert_eq!(status.message(), "Update-with-Start could not be executed.");
        let statuses = multi_operation_statuses(&status);
        assert_eq!(statuses.len(), 2);
        assert_eq!(
            (statuses[0].0, statuses[0].1.as_str()),
            (code as i32, message)
        );
        assert_eq!(statuses[1].0, Code::Aborted as i32);
    }
    assert_eq!(describe_run(&grpc, "checked").await, closed);
}

/// Waiting for ADMITTED is refused with v1.32.0's PermissionDenied, after the
/// update's other request checks and before the workflow is looked up; in
/// ExecuteMultiOperation it is the update operation's error
/// (service/frontend/workflow_handler.go:819-838, 891-899, 5398, 5428-5479;
/// service/frontend/errors.go:109 @ v1.32.0).
#[tokio::test]
async fn an_update_waiting_for_admitted_is_refused_with_permission_denied() {
    use prost::Message as _;

    const PERMISSION_DENIED_FAILURE: &str =
        "type.googleapis.com/temporal.api.errordetails.v1.PermissionDeniedFailure";
    let grpc = grpc_with_registered_attributes().await;
    let admitted = enums::UpdateWorkflowExecutionLifecycleStage::Admitted;

    // No such workflow: the refusal comes before the lookup.
    let status = grpc
        .update_workflow_execution(Request::new(update_request("absent", admitted)))
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(status.message(), ADMITTED_NOT_SUPPORTED);
    let details = RpcStatus::decode(status.details()).unwrap();
    assert_eq!(details.details.len(), 1);
    assert_eq!(details.details[0].type_url, PERMISSION_DENIED_FAILURE);
    let failure =
        tokeira_proto::public::temporal::api::errordetails::v1::PermissionDeniedFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
    assert_eq!(failure.reason, "");

    // The same on a running workflow.
    assert_eq!(
        start_by(&grpc, StartPath::Start, start_request("running")).await,
        Ok(())
    );
    let status = grpc
        .update_workflow_execution(Request::new(update_request("running", admitted)))
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(status.message(), ADMITTED_NOT_SUPPORTED);

    // The update's earlier checks answer first.
    let mut unnamed = update_request("absent", admitted);
    unnamed
        .request
        .as_mut()
        .unwrap()
        .input
        .as_mut()
        .unwrap()
        .name = String::new();
    let status = grpc
        .update_workflow_execution(Request::new(unnamed))
        .await
        .expect_err("refused");
    assert_eq!(refused(status), "Update name is not set on request.");

    // ExecuteMultiOperation: the update's error, the start aborted, and
    // nothing started.
    let aborted = (
        Code::Aborted as i32,
        "Operation was aborted.".to_owned(),
        vec![
            "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted".to_owned(),
        ],
    );
    let denied = (
        Code::PermissionDenied as i32,
        ADMITTED_NOT_SUPPORTED.to_owned(),
        vec![PERMISSION_DENIED_FAILURE.to_owned()],
    );
    let status = multi_operation(
        &grpc,
        start_request("multi"),
        update_request("multi", admitted),
    )
    .await
    .expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(
        multi_operation_statuses(&status),
        vec![aborted.clone(), denied.clone()]
    );
    assert_eq!(describe_run(&grpc, "multi").await, Err(Code::NotFound));

    // It comes before the update's run ID prohibitions.
    let mut with_run = update_request("multi", admitted);
    with_run.first_execution_run_id = "b4b3e1f0-0000-0000-0000-000000000000".into();
    let status = multi_operation(&grpc, start_request("multi"), with_run)
        .await
        .expect_err("refused");
    assert_eq!(
        multi_operation_statuses(&status),
        vec![aborted, denied.clone()]
    );

    // Beside a fault of the start's, each operation carries its own; the
    // same where the start's fault is among its search attributes.
    let mut faulty = start_request("multi");
    faulty.workflow_type = None;
    let status = multi_operation(&grpc, faulty, update_request("multi", admitted))
        .await
        .expect_err("refused");
    let statuses = multi_operation_statuses(&status);
    assert_eq!(statuses[0].0, Code::InvalidArgument as i32);
    assert_eq!(statuses[0].1, "WorkflowType is not set on request.");
    assert_eq!(statuses[1], denied);
    let mut faulty = start_request("multi");
    faulty.search_attributes = attributes(&[("Unregistered", json("\"a\""))]);
    let status = multi_operation(&grpc, faulty, update_request("multi", admitted))
        .await
        .expect_err("refused");
    let statuses = multi_operation_statuses(&status);
    assert_eq!(statuses[0].0, Code::InvalidArgument as i32, "{statuses:?}");
    assert_eq!(statuses[1], denied);
    // Sound search attributes leave the start aborted.
    let mut sound = start_request("multi");
    sound.search_attributes = attributes(&[("CustomKeyword", typed("\"a\"", "Keyword"))]);
    let status = multi_operation(&grpc, sound, update_request("multi", admitted))
        .await
        .expect_err("refused");
    let statuses = multi_operation_statuses(&status);
    assert_eq!(statuses[0].0, Code::Aborted as i32, "{statuses:?}");
    assert_eq!(statuses[1], denied);
    assert_eq!(describe_run(&grpc, "multi").await, Err(Code::NotFound));
}

#[allow(deprecated)]
fn override_of(
    form: &str,
) -> tokeira_proto::public::temporal::api::workflow::v1::VersioningOverride {
    use tokeira_proto::public::temporal::api::{
        deployment::v1 as deployment,
        workflow::v1::{VersioningOverride, versioning_override},
    };
    match form {
        "one_time" => VersioningOverride {
            r#override: Some(versioning_override::Override::OneTime(
                versioning_override::OneTimeOverride {
                    target_deployment_version: Some(deployment::WorkerDeploymentVersion {
                        deployment_name: "absent-deployment".into(),
                        build_id: "build".into(),
                    }),
                },
            )),
            ..Default::default()
        },
        "pinned" | "unknown_pin" => VersioningOverride {
            r#override: Some(versioning_override::Override::Pinned(
                versioning_override::PinnedOverride {
                    behavior: if form == "unknown_pin" {
                        42
                    } else {
                        versioning_override::PinnedOverrideBehavior::Pinned as i32
                    },
                    version: Some(deployment::WorkerDeploymentVersion {
                        deployment_name: "absent-deployment".into(),
                        build_id: "build".into(),
                    }),
                },
            )),
            ..Default::default()
        },
        "pinned_version" => VersioningOverride {
            behavior: enums::VersioningBehavior::Pinned as i32,
            pinned_version: "absent-deployment.build".into(),
            ..Default::default()
        },
        "deployment" => VersioningOverride {
            behavior: enums::VersioningBehavior::Pinned as i32,
            deployment: Some(deployment::Deployment {
                series_name: "absent-deployment".into(),
                build_id: "build".into(),
            }),
            ..Default::default()
        },
        other => panic!("unknown form {other}"),
    }
}

const VERSION_NOT_IN_QUEUE: &str = "Pinned version 'absent-deployment:build' is not present in task queue 'validation' of type 'Workflow'";

struct DeploymentWrites {
    store: Arc<InMemoryStore>,
    fail_listing: AtomicBool,
    fail_registration: AtomicBool,
    #[cfg(feature = "dsql-integration")]
    refusals: AtomicUsize,
    #[cfg(feature = "dsql-integration")]
    stored: std::sync::Mutex<Option<Vec<u8>>>,
    writes: AtomicUsize,
    draining: Notify,
    stall: bool,
}

#[async_trait]
impl WorkerDeploymentRepository for DeploymentWrites {
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        if self.fail_registration.load(Ordering::Relaxed) {
            anyhow::bail!("deployment storage failed");
        }
        #[cfg(feature = "dsql-integration")]
        {
            tokeira_storage::dsql::run_repository::repeat_read_for_test(|| {
                if self
                    .refusals
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok()
                {
                    return tokeira_storage::test_hooks::repository::backend_fault(
                        tokeira_storage::test_hooks::StoreFault::SerializationConflict,
                    );
                }
                Ok(())
            })
            .await?;
            if let Some(bytes) = self.stored.lock().unwrap().as_ref() {
                return tokeira_storage::dsql::codec::decode_worker_deployment(bytes).map(Some);
            }
        }
        self.store.load_deployment(key).await
    }

    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "dsql-integration")]
        if let Some(bytes) = self.stored.lock().unwrap().as_mut() {
            *bytes = tokeira_storage::dsql::codec::encode_worker_deployment(&record)?;
        }
        let draining = record
            .versions
            .values()
            .any(|v| v.status == WorkerDeploymentVersionStatus::Draining);
        if draining && self.stall {
            self.draining.notify_one();
            return std::future::pending().await;
        }
        let result = self.store.put_deployment(record, expected).await?;
        if draining && matches!(result, DeploymentCasResult::Applied { .. }) {
            self.draining.notify_one();
        }
        Ok(result)
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        self.store.delete_deployment(key, expected).await
    }

    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize> {
        self.store.count_deployments(namespace_id, limit).await
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        self.store
            .list_deployments(namespace_id, after, limit)
            .await
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        if self.fail_listing.load(Ordering::Relaxed) {
            anyhow::bail!("routing listing failed");
        }
        self.store.list_all_for_namespace(namespace_id).await
    }
}

async fn observe_deployment_writes(
    store: Arc<InMemoryStore>,
    stall: bool,
) -> (WorkflowServiceGrpc, Arc<DeploymentWrites>) {
    let writes = Arc::new(DeploymentWrites {
        store: store.clone(),
        fail_listing: AtomicBool::new(false),
        fail_registration: AtomicBool::new(false),
        #[cfg(feature = "dsql-integration")]
        refusals: AtomicUsize::new(0),
        #[cfg(feature = "dsql-integration")]
        stored: Default::default(),
        writes: AtomicUsize::new(0),
        draining: Notify::new(),
        stall,
    });
    let service = build_service_with_repository(
        store,
        writes.clone(),
        vec![ResolvedNamespace::default()],
        Arc::new(EmptyVisibilityApi),
        |runtime| runtime,
    )
    .await;
    (WorkflowServiceGrpc::new(service), writes)
}

#[tokio::test(start_paused = true)]
async fn describe_first_load_error_reaches_the_workflow_root_but_other_types_wait() {
    let (grpc, writes) = observe_deployment_writes(Arc::new(InMemoryStore::default()), false).await;
    writes.fail_listing.store(true, Ordering::Relaxed);
    let service = CallDeadlineLayer.layer(grpc.into_service());
    for (kind, name, enhanced, timeout, code, millis) in [
        (
            enums::TaskQueueType::Workflow,
            QUEUE,
            false,
            Some("1500m"),
            Code::Unavailable,
            0,
        ),
        (
            enums::TaskQueueType::Activity,
            QUEUE,
            true,
            Some("1500m"),
            Code::Unavailable,
            0,
        ),
        (
            enums::TaskQueueType::Workflow,
            "/_sys/validation/1",
            false,
            Some("1500m"),
            Code::DeadlineExceeded,
            1500,
        ),
        (
            enums::TaskQueueType::Activity,
            QUEUE,
            false,
            Some("1500m"),
            Code::DeadlineExceeded,
            1500,
        ),
        (
            enums::TaskQueueType::Nexus,
            QUEUE,
            false,
            Some("1500m"),
            Code::DeadlineExceeded,
            1500,
        ),
        (
            enums::TaskQueueType::Activity,
            QUEUE,
            false,
            None,
            Code::DeadlineExceeded,
            60_000,
        ),
        (
            enums::TaskQueueType::Nexus,
            QUEUE,
            false,
            Some("120S"),
            Code::DeadlineExceeded,
            60_000,
        ),
    ] {
        let describe = workflowservice::DescribeTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: name.into(),
                ..Default::default()
            }),
            task_queue_type: kind as i32,
            api_mode: if enhanced {
                enums::DescribeTaskQueueMode::Enhanced as i32
            } else {
                0
            },
            versions: enhanced.then(Default::default),
            ..Default::default()
        };
        let body = prost::Message::encode_to_vec(&describe);
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(body.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(&body);
        let mut request = http::Request::post(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueue",
        )
        .header("content-type", "application/grpc");
        if let Some(timeout) = timeout {
            request = request.header("grpc-timeout", timeout);
        }
        let request = request
            .body(tonic::body::Body::new(Full::new(Bytes::from(frame))))
            .unwrap();
        let start = tokio::time::Instant::now();
        let response = service.clone().oneshot(request).await.unwrap();
        let status = tonic::Status::from_header_map(response.headers()).unwrap();
        assert_eq!(status.code(), code, "{kind:?}");
        if code == Code::DeadlineExceeded {
            assert_eq!(status.message(), "context deadline exceeded");
        }
        assert_eq!(start.elapsed(), std::time::Duration::from_millis(millis));
    }
}

async fn deployment_queues() -> (WorkflowServiceGrpc, Arc<InMemoryStore>) {
    let (grpc, writes) = deployment_queues_observed(false).await;
    (grpc, writes.store.clone())
}

async fn full_deployment() -> (WorkflowServiceGrpc, Arc<InMemoryStore>, DeploymentKey) {
    let (grpc, store) = deployment_queues().await;
    let key = DeploymentKey {
        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
        deployment_name: DeploymentName("d".into()),
    };
    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
    let expected = record.conflict_token;
    let mut draining = record.versions.remove(&BuildId("b1".into())).unwrap();
    draining.status = WorkerDeploymentVersionStatus::Draining;
    draining.drainage_info = Some(DrainageInfo {
        status: VersionDrainageStatus::Draining,
        last_changed_time: record.create_time,
        last_checked_time: record.create_time,
    });
    for i in 1..100 {
        draining.build_id = BuildId(format!("draining-{i}"));
        record
            .versions
            .insert(draining.build_id.clone(), draining.clone());
    }
    let current = record.versions.get_mut(&BuildId("b2".into())).unwrap();
    current
        .polled_task_queues
        .extend((1..100).map(|i| VersionTaskQueue {
            name: format!("queue-{i}"),
            task_queue_type: DeploymentTaskQueueType::Workflow,
        }));
    assert!(matches!(
        store.put_deployment(record, Some(expected)).await.unwrap(),
        DeploymentCasResult::Applied { .. }
    ));

    (grpc, store, key)
}

fn deployment_poll(build: &str, queue: &str) -> Request<PollWorkflowTaskQueueRequest> {
    worker_poll(PollWorkflowTaskQueueRequest {
        namespace: "default".into(),
        task_queue: Some(TaskQueue {
            name: queue.into(),
            ..Default::default()
        }),
        identity: build.into(),
        deployment_options: Some(worker_deployment_options("d", build)),
        ..Default::default()
    })
}

/// A worker's sticky queue counts as the normal task queue that it belongs to, so
/// it isn't one of the version's task queues and takes no place among them. This
/// holds for every type of task (`common/tqid/task_queue_id.go:180-185 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_sticky_poll_registers_its_normal_task_queue() {
    async fn poll(grpc: &WorkflowServiceGrpc, build: &str, kind: DeploymentTaskQueueType) {
        let task_queue = Some(TaskQueue {
            name: "one-workers-cache".into(),
            kind: enums::TaskQueueKind::Sticky as i32,
            normal_name: QUEUE.into(),
        });
        let (namespace, identity) = ("default".into(), build.into());
        let deployment_options = Some(worker_deployment_options("d", build));
        match kind {
            DeploymentTaskQueueType::Workflow => {
                let poll = worker_poll(PollWorkflowTaskQueueRequest {
                    namespace,
                    task_queue,
                    identity,
                    deployment_options,
                    ..Default::default()
                });
                grpc.poll_workflow_task_queue(poll).await.unwrap();
            }
            DeploymentTaskQueueType::Activity => {
                let poll = worker_poll(workflowservice::PollActivityTaskQueueRequest {
                    namespace,
                    task_queue,
                    identity,
                    deployment_options,
                    ..Default::default()
                });
                grpc.poll_activity_task_queue(poll).await.unwrap();
            }
            DeploymentTaskQueueType::Nexus => {
                let poll = worker_poll(workflowservice::PollNexusTaskQueueRequest {
                    namespace,
                    task_queue,
                    identity,
                    deployment_options,
                    ..Default::default()
                });
                grpc.poll_nexus_task_queue(poll).await.unwrap();
            }
            DeploymentTaskQueueType::Unspecified => unreachable!("not a type of poll"),
        }
    }

    // The version already has as many task queues as it may have, among them the
    // normal one for these two types.
    let (grpc, store, key) = full_deployment().await;
    let full = store.load_deployment(&key).await.unwrap().unwrap();
    for kind in [
        DeploymentTaskQueueType::Workflow,
        DeploymentTaskQueueType::Activity,
    ] {
        poll(&grpc, "b2", kind).await;
        let polled = store.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(polled.versions, full.versions, "{kind:?}");
    }

    // A worker's sticky poll can arrive before its poll of the normal queue.
    for task_queue_type in [
        DeploymentTaskQueueType::Workflow,
        DeploymentTaskQueueType::Activity,
        DeploymentTaskQueueType::Nexus,
    ] {
        let (grpc, store) = deployment_queues().await;
        poll(&grpc, "b3", task_queue_type).await;
        let record = store.load_deployment(&key).await.unwrap().unwrap();
        let registered = &record.versions[&BuildId("b3".into())].polled_task_queues;
        let normal = VersionTaskQueue {
            name: QUEUE.into(),
            task_queue_type,
        };
        assert_eq!(registered.iter().collect::<Vec<_>>(), [&normal]);
    }
}

#[tokio::test(start_paused = true)]
async fn first_poll_reports_version_and_task_queue_limits() {
    let (grpc, store, key) = full_deployment().await;
    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
    for name in ["one", "two"] {
        record.name = DeploymentName(name.into());
        assert!(matches!(
            store.put_deployment(record.clone(), None).await.unwrap(),
            DeploymentCasResult::Applied { .. }
        ));
    }
    for (build, queue, message) in [
        (
            "extra",
            "extra",
            "cannot add version d.extra since maximum number of versions (100) have been registered in the deployment",
        ),
        (
            "b2",
            "extra",
            "cannot add task queue extra since maximum number of task queues (100) have been registered in deployment",
        ),
        (
            "extra",
            QUEUE,
            "exceeding maximum number of Deployment Versions in this task queue (limit = 200)",
        ),
    ] {
        let start = tokio::time::Instant::now();
        let status = grpc
            .poll_workflow_task_queue(deployment_poll(build, queue))
            .await
            .unwrap_err();
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(5));
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), message);
        assert_eq!(
            status
                .metadata()
                .get("x-resource-exhausted-cause")
                .expect("deployment limit cause"),
            "WorkerDeploymentLimits"
        );
        assert_eq!(
            status
                .metadata()
                .get("x-resource-exhausted-scope")
                .expect("deployment limit scope"),
            "Namespace"
        );
        let rpc = RpcStatus::decode(status.details()).unwrap();
        assert_eq!(rpc.code, Code::ResourceExhausted as i32);
        assert_eq!(rpc.message, message);
        assert_eq!(rpc.details.len(), 1);
        let detail = &rpc.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
        let failure = ResourceExhaustedFailure::decode(detail.value.as_slice()).unwrap();
        assert_eq!(
            failure.cause(),
            enums::ResourceExhaustedCause::WorkerDeploymentLimits
        );
        assert_eq!(failure.scope(), enums::ResourceExhaustedScope::Namespace);
    }
}

#[tokio::test(start_paused = true)]
async fn routing_without_pollers_masks_version_capacity_as_internal() {
    let (grpc, store, key) = full_deployment().await;
    let before = store.load_deployment(&key).await.unwrap().unwrap();
    let start = tokio::time::Instant::now();
    let current = grpc
        .set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "d".into(),
                build_id: "extra".into(),
                allow_no_pollers: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    let ramping = grpc
        .set_worker_deployment_ramping_version(Request::new(
            workflowservice::SetWorkerDeploymentRampingVersionRequest {
                namespace: "default".into(),
                deployment_name: "d".into(),
                build_id: "extra".into(),
                percentage: 25.0,
                allow_no_pollers: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    let message = b"cannot add version d.extra since maximum number of versions (100) have been registered in the deployment";
    let expected = format!(
        "something went wrong, please retry ({:08x})",
        tokeira_runtime::fingerprint32(message)
    );
    for status in [current, ramping] {
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), expected);
        assert!(status.details().is_empty());
        assert!(!status.metadata().contains_key("x-resource-exhausted-cause"));
    }
    assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), before);
}

#[tokio::test(start_paused = true)]
async fn eight_refused_root_polls_finish_four_at_a_time_and_a_waiter_can_time_out() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    writes.fail_registration.store(true, Ordering::Relaxed);
    let mut short = deployment_poll("new", QUEUE);
    short.set_timeout(std::time::Duration::from_secs(3));
    let start = tokio::time::Instant::now();
    let refused = |worker: &str, seconds| {
        let mut request = deployment_poll("new", QUEUE);
        request.get_mut().identity = worker.into();
        let poll = grpc.poll_workflow_task_queue(request);
        async move {
            assert_eq!(poll.await.unwrap_err().code(), Code::Unavailable);
            assert_eq!(start.elapsed(), std::time::Duration::from_secs(seconds));
        }
    };
    tokio::join!(
        biased;
        refused("first", 5),
        refused("second", 5),
        refused("third", 5),
        refused("fourth", 5),
        async {
            let error = grpc.poll_workflow_task_queue(short).await.unwrap_err();
            assert_eq!(error.code(), Code::DeadlineExceeded);
            assert_eq!(error.message(), "context deadline exceeded");
            assert_eq!(start.elapsed(), std::time::Duration::from_secs(2));
        },
        refused("fifth", 10),
        refused("sixth", 10),
        refused("seventh", 10),
        refused("eighth", 10),
    );
}

#[tokio::test(start_paused = true)]
async fn a_worker_poll_without_an_rpc_deadline_is_rejected_before_registration() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    let mut request = deployment_poll("new", QUEUE);
    request.metadata_mut().remove("grpc-timeout");
    let start = tokio::time::Instant::now();
    let error = grpc.poll_workflow_task_queue(request).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), "Context timeout is not set.");
    assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    assert_eq!(writes.writes.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn registration_deadline_releases_the_queue_and_other_failures_are_unavailable() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    writes.fail_registration.store(true, Ordering::Relaxed);
    let mut short = deployment_poll("new", QUEUE);
    short.set_timeout(std::time::Duration::from_secs(3));
    let start = tokio::time::Instant::now();
    let (first, _, _, _, next) = tokio::join!(
        biased;
        async {
            let error = grpc.poll_workflow_task_queue(short).await.unwrap_err();
            assert_eq!(start.elapsed(), std::time::Duration::from_secs(3));
            error
        },
        grpc.poll_workflow_task_queue(deployment_poll("new", QUEUE)),
        grpc.poll_workflow_task_queue(deployment_poll("new", QUEUE)),
        grpc.poll_workflow_task_queue(deployment_poll("new", QUEUE)),
        grpc.poll_workflow_task_queue(deployment_poll("new", QUEUE)),
    );
    assert_eq!(first.code(), Code::DeadlineExceeded);
    assert_eq!(first.message(), "context deadline exceeded");
    let error = next.unwrap_err();
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(8));
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(
        error.message(),
        "task queue is not ready to process polls from this deployment version, try again shortly"
    );
    assert!(error.details().is_empty());
}

// The worker is recorded before its version is registered, as for the other two
// polls (service/matching/task_queue_partition_manager.go:832-835 and
// service/matching/physical_task_queue_manager.go:499-510 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_nexus_worker_shows_as_a_poller_even_when_its_version_is_refused() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    writes.fail_registration.store(true, Ordering::Relaxed);
    let options = worker_deployment_options("d", "new");
    let error = grpc
        .poll_nexus_task_queue(worker_poll(workflowservice::PollNexusTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: QUEUE.into(),
                ..Default::default()
            }),
            identity: "worker".into(),
            deployment_options: Some(options.clone()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);

    let pollers = grpc
        .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: QUEUE.into(),
                ..Default::default()
            }),
            task_queue_type: tokeira_proto::enums::TaskQueueType::Nexus as i32,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .pollers;
    assert_eq!(pollers.len(), 1);
    assert_eq!(pollers[0].identity, "worker");
    assert_eq!(pollers[0].deployment_options, Some(options));
}

async fn deployment_queues_observed(stall: bool) -> (WorkflowServiceGrpc, Arc<DeploymentWrites>) {
    let store = Arc::new(InMemoryStore::default());
    let registry = tokeira_runtime::DeploymentRegistry::new(store.clone(), Default::default());
    for build in ["b1", "b2"] {
        for task_queue_type in [
            tokeira_storage::DeploymentTaskQueueType::Workflow,
            tokeira_storage::DeploymentTaskQueueType::Activity,
        ] {
            registry
                .register_polled_deployment(tokeira_runtime::RegisterPolledDeployment {
                    namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                    deployment_name: tokeira_storage::DeploymentName("d".into()),
                    build_id: tokeira_storage::BuildId(build.into()),
                    task_queue: QUEUE.into(),
                    task_queue_type,
                    identity: build.into(),
                })
                .await
                .unwrap();
        }
    }
    registry
        .set_current_version(tokeira_runtime::SetCurrent {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            deployment_name: tokeira_storage::DeploymentName("d".into()),
            build_id: Some(tokeira_storage::BuildId("b2".into())),
            conflict_token: None,
            identity: "operator".into(),
            allow_no_pollers: true,
            ignore_missing_task_queues: true,
        })
        .await
        .unwrap();
    observe_deployment_writes(store, stall).await
}

#[cfg(feature = "dsql-integration")]
#[tokio::test]
async fn deployment_reads_repeat_refusals_and_preserve_a_later_suffix() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    let describe = async || {
        grpc.describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".into(),
                deployment_name: "d".into(),
            },
        ))
        .await
    };
    writes.refusals.store(1, Ordering::Relaxed);
    describe().await.unwrap();
    writes.refusals.store(6, Ordering::Relaxed);
    let refused = describe().await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(
        refused.message(),
        "too many requests issued to Worker Deployment 'd'. Please try again later"
    );
    assert_eq!(writes.refusals.swap(0, Ordering::Relaxed), 1);

    let record = writes
        .store
        .load_deployment(&DeploymentKey {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName("d".into()),
        })
        .await
        .unwrap()
        .unwrap();
    let mut bytes = tokeira_storage::dsql::codec::encode(&record).unwrap();
    bytes.extend([255, 1, 2]);
    *writes.stored.lock().unwrap() = Some(bytes.clone());
    let before = writes.store.snapshot().await.unwrap();
    let count = writes.writes.load(Ordering::Relaxed);
    let read = describe().await.unwrap_err();
    let change = grpc
        .set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "d".into(),
                build_id: "b1".into(),
                identity: "operator".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    for status in [read, change] {
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(
            status.message(),
            "stored data is not readable by this node, please retry"
        );
    }
    assert_eq!(writes.writes.load(Ordering::Relaxed), count);
    assert_eq!(*writes.stored.lock().unwrap(), Some(bytes));
    assert_eq!(writes.store.snapshot().await.unwrap(), before);

    // Metadata that no longer fits is the caller's to change, so the caller reads how.
    let bytes = tokeira_storage::dsql::codec::encode_worker_deployment(&record).unwrap();
    *writes.stored.lock().unwrap() = Some(bytes.clone());
    let too_large = grpc
        .update_worker_deployment_version_metadata(Request::new(
            workflowservice::UpdateWorkerDeploymentVersionMetadataRequest {
                namespace: "default".into(),
                deployment_version: Some(deployment_version("d", "b1")),
                upsert_entries: [(
                    "notes".to_owned(),
                    Payload {
                        data: vec![0; 1_100_000],
                        ..Default::default()
                    },
                )]
                .into(),
                identity: "operator".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(too_large.code(), Code::FailedPrecondition, "{too_large:?}");
    assert!(
        too_large.message().contains("Reduce version metadata"),
        "{too_large:?}"
    );
    assert_eq!(*writes.stored.lock().unwrap(), Some(bytes));
}

fn route_to(form: &str, build: &str) -> RouteOverride {
    let mut route = override_of(form);
    let version = Some(deployment_version("d", build));
    match route.r#override.as_mut().unwrap() {
        Route::Pinned(pin) => pin.version = version,
        Route::OneTime(movement) => movement.target_deployment_version = version,
        _ => panic!("expected a routing target"),
    }
    route
}

async fn update_route(grpc: &WorkflowServiceGrpc, route: RouteOverride) {
    grpc.update_workflow_execution_options(Request::new(
        workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "default".into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "move".into(),
                run_id: String::new(),
            }),
            workflow_execution_options: Some(WorkflowExecutionOptions {
                versioning_override: Some(route),
                ..Default::default()
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["versioning_override".into()],
            }),
            identity: "operator".into(),
        },
    ))
    .await
    .unwrap();
}

async fn deployment_status(
    store: &InMemoryStore,
    name: &str,
    build: &str,
) -> WorkerDeploymentVersionStatus {
    store
        .load_deployment(&DeploymentKey {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName(name.into()),
        })
        .await
        .unwrap()
        .unwrap()
        .versions[&BuildId(build.into())]
        .status
}

async fn child_test_history(grpc: &WorkflowServiceGrpc, id: &str) -> Vec<HistoryEvent> {
    run_history(grpc, id, "").await
}

async fn run_history(grpc: &WorkflowServiceGrpc, id: &str, run_id: &str) -> Vec<HistoryEvent> {
    grpc.get_workflow_execution_history(Request::new(
        workflowservice::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: id.into(),
                run_id: run_id.into(),
            }),
            ..Default::default()
        },
    ))
    .await
    .unwrap()
    .into_inner()
    .history
    .unwrap()
    .events
}

#[tokio::test]
#[allow(deprecated)] // The legacy pair remains a wire fallback even when options are present.
async fn eager_start_and_completion_record_distinct_worker_fields() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;
    for (id, legacy) in [("with-legacy", true), ("without-legacy", false)] {
        let mut start = start_request(id);
        start.request_eager_execution = true;
        start.eager_worker_deployment_options = Some(worker_deployment_options(
            "ignored",
            if legacy { "build" } else { "" },
        ));
        let response = grpc
            .start_workflow_execution(Request::new(start))
            .await
            .unwrap()
            .into_inner();
        let task = response.eager_workflow_task.unwrap();
        let key = store
            .resolve_execution(&ExecutionRef {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                workflow_id: WorkflowId(id.into()),
                run_id: None,
            })
            .await
            .unwrap()
            .unwrap();
        let LoadedRun::Existing(state) = store.load_run(key).await.unwrap() else {
            panic!("missing run")
        };
        assert!(state.deployment.is_none() && state.build_id.is_none());
        assert!(
            state
                .pending_workflow_task
                .unwrap()
                .target_deployment_version
                .is_none()
        );
        let mut reply = RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            deployment_options: Some(worker_deployment_options("__bad.name", "b")),
            ..Default::default()
        };
        let error = grpc
            .respond_workflow_task_completed(Request::new(reply.clone()))
            .await
            .unwrap_err();
        assert_eq!(refused(error), "worker deployment name cannot contain '.'");
        reply.deployment_options = Some(deployment::WorkerDeploymentOptions {
            deployment_name: "blue".into(),
            worker_versioning_mode: enums::WorkerVersioningMode::Unversioned as i32,
            build_id: "ignored".into(),
        });
        if legacy {
            reply.deployment = Some(deployment::Deployment {
                series_name: "red".into(),
                build_id: "a".into(),
            });
            reply.versioning_behavior = enums::VersioningBehavior::Pinned as i32;
        }
        grpc.respond_workflow_task_completed(Request::new(reply))
            .await
            .unwrap();
        let history = child_test_history(&grpc, id).await;
        let completed = history
            .iter()
            .find_map(|event| match event.attributes.as_ref()? {
                Attributes::WorkflowTaskCompletedEventAttributes(attrs) => Some(attrs),
                _ => None,
            })
            .unwrap();
        assert_eq!(completed.worker_deployment_name, "blue");
        assert_eq!(
            completed.deployment_version,
            legacy.then(|| deployment_version("red", "a"))
        );
        assert_eq!(
            completed.versioning_behavior,
            enums::VersioningBehavior::Unspecified as i32
        );
        let info = grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: Some(WorkflowExecution {
                        workflow_id: id.into(),
                        run_id: response.run_id,
                    }),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap();
        assert_eq!(info.worker_deployment_name, "blue");
        assert!(info.assigned_build_id.is_empty() && info.inherited_build_id.is_empty());
        assert!(info.versioning_info.is_none());
    }
}

fn continue_with_build(task_queue: Option<TaskQueue>) -> Command {
    Command {
        command_type: enums::CommandType::ContinueAsNewWorkflowExecution as i32,
        attributes: Some(
            command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                ContinueAsNewWorkflowExecutionCommandAttributes {
                    inherit_build_id: true,
                    task_queue,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

async fn legacy_poll(
    grpc: &WorkflowServiceGrpc,
    versioned: bool,
) -> workflowservice::PollWorkflowTaskQueueResponse {
    let task = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(),
            identity: "worker".into(),
            worker_version_capabilities: versioned.then(|| WorkerVersionCapabilities {
                build_id: "b".into(),
                use_versioning: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!task.task_token.is_empty());
    task
}

fn legacy_reply(
    token: Vec<u8>,
    versioned: bool,
    commands: Vec<Command>,
) -> RespondWorkflowTaskCompletedRequest {
    RespondWorkflowTaskCompletedRequest {
        namespace: "default".into(),
        task_token: token,
        identity: "worker".into(),
        commands,
        worker_version_stamp: Some(tokeira_proto::common::WorkerVersionStamp {
            build_id: "b".into(),
            use_versioning: versioned,
        }),
        ..Default::default()
    }
}

async fn assert_command_failure(
    commands: Vec<Command>,
    cause: enums::WorkflowTaskFailedCause,
    message: &str,
) {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    assert_command_failure_on(grpc, commands, cause, message).await;
}

async fn assert_command_failure_on(
    grpc: WorkflowServiceGrpc,
    commands: Vec<Command>,
    cause: enums::WorkflowTaskFailedCause,
    message: &str,
) {
    let run = grpc
        .start_workflow_execution(Request::new(start_request("parent")))
        .await
        .unwrap()
        .into_inner();
    let task = legacy_poll(&grpc, false).await;
    let error = grpc
        .respond_workflow_task_completed(Request::new(legacy_reply(
            task.task_token,
            false,
            commands,
        )))
        .await
        .unwrap_err();
    assert_eq!(refused(error), message);
    let history = run_history(&grpc, "parent", &run.run_id).await;
    let failures: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
            Some(
                Attributes::WorkflowTaskCompletedEventAttributes(_)
                | Attributes::ActivityTaskScheduledEventAttributes(_)
                | Attributes::WorkflowExecutionContinuedAsNewEventAttributes(_)
                | Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(_)
                | Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(_)
                | Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(_)
                | Attributes::WorkflowPropertiesModifiedEventAttributes(_),
            ) => panic!("command took effect"),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].cause, cause as i32);
    assert_eq!(failures[0].failure.as_ref().unwrap().message, message);
}

#[tokio::test]
async fn continue_as_new_type_limit_precedes_queue_and_timeout() {
    let name = "é".repeat(500) + "x";
    for bad_queue in [false, true] {
        let mut command = continue_with_build(None);
        let Some(command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
            &mut command.attributes
        else {
            unreachable!()
        };
        attrs.workflow_type = Some(tokeira_proto::common::WorkflowType { name: name.clone() });
        if bad_queue {
            attrs.task_queue = Some(TaskQueue {
                name: "temporal-sys-per-ns-private".into(),
                ..Default::default()
            });
            attrs.workflow_run_timeout = Some(prost_types::Duration {
                seconds: -1,
                nanos: 0,
            });
        }
        assert_command_failure(
            vec![command],
            enums::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
            &format!("BadContinueAsNewAttributes: WorkflowType on ContinueAsNewWorkflowExecutionCommand exceeds length limit. WorkflowType={name} Length=1001 Limit=1000"),
        ).await;
    }
}

fn activity_command(change: impl FnOnce(&mut ScheduleActivityTaskCommandAttributes)) -> Command {
    let mut command = schedule_on_deployment_queue();
    let Some(command::Attributes::ScheduleActivityTaskCommandAttributes(attrs)) =
        &mut command.attributes
    else {
        unreachable!()
    };
    change(attrs);
    command
}

#[tokio::test]
async fn schedule_activity_queue_length_precedes_reservation_and_priority() {
    let prefix = "temporal-sys-per-ns-";
    for sticky in [false, true] {
        let command = activity_command(|attrs| {
            attrs.priority = Some(Priority {
                priority_key: -1,
                ..Default::default()
            });
            let queue = attrs.task_queue.as_mut().unwrap();
            if sticky {
                queue.name = format!("{prefix}private");
                queue.kind = enums::TaskQueueKind::Sticky as i32;
                queue.normal_name = "a".repeat(1001);
            } else {
                queue.name = format!("{prefix}{}", "a".repeat(1001 - prefix.len()));
            }
        });
        assert_command_failure(
            vec![command],
            enums::WorkflowTaskFailedCause::BadScheduleActivityAttributes,
            "BadScheduleActivityAttributes: taskQueue length exceeds limit",
        )
        .await;
    }
}

#[tokio::test]
async fn schedule_activity_priority_fails_the_task_before_timeouts() {
    for (priority, reason) in [
        (
            Priority {
                priority_key: -1,
                ..Default::default()
            },
            "priority key can't be negative",
        ),
        (
            Priority {
                fairness_key: "é".repeat(33),
                ..Default::default()
            },
            "fairness key length exceeds limit",
        ),
        (
            Priority {
                fairness_weight: -1.0,
                ..Default::default()
            },
            "must be greater than zero",
        ),
    ] {
        let command = activity_command(|attrs| {
            if priority.priority_key == 0 {
                attrs.start_to_close_timeout = Some(prost_types::Duration {
                    seconds: -1,
                    nanos: 0,
                });
            }
            attrs.priority = Some(priority);
        });
        assert_command_failure(
            vec![command],
            enums::WorkflowTaskFailedCause::BadScheduleActivityAttributes,
            &format!("BadScheduleActivityAttributes: invalid priorities: {reason}"),
        )
        .await;
    }
}

#[tokio::test]
async fn schedule_activity_priority_respects_earlier_commands_and_fields() {
    let invalid = || {
        Some(Priority {
            priority_key: -1,
            ..Default::default()
        })
    };
    let bad_policy = || {
        Some(RetryPolicy {
            maximum_attempts: -1,
            ..Default::default()
        })
    };
    let cause = enums::WorkflowTaskFailedCause::BadScheduleActivityAttributes;
    let retry =
        "BadScheduleActivityAttributes: MaximumAttempts cannot be negative on retry policy.";
    assert_command_failure(
        vec![
            activity_command(|attrs| attrs.retry_policy = bad_policy()),
            activity_command(|attrs| attrs.priority = invalid()),
        ],
        cause,
        retry,
    )
    .await;
    let command = activity_command(|attrs| {
        attrs.priority = invalid();
        attrs.retry_policy = bad_policy();
    });
    assert_command_failure(vec![command], cause, retry).await;
    let command = activity_command(|attrs| {
        attrs.priority = invalid();
        attrs.activity_type = Some(ActivityType {
            name: "t".repeat(1001),
        });
    });
    assert_command_failure(
        vec![command],
        cause,
        "BadScheduleActivityAttributes: activityType exceeds length limit. Length=1001 Limit=1000",
    )
    .await;
    let command = activity_command(|attrs| {
        attrs.priority = invalid();
        attrs.task_queue.as_mut().unwrap().name = "temporal-sys-per-ns-private".into();
    });
    assert_command_failure(vec![command], cause,
        "BadScheduleActivityAttributes: cannot use internal per-namespace task queue:temporal-sys-per-ns-private (in parent component task queue: validation)").await;
}

#[tokio::test]
async fn legacy_build_cross_queue_refusals_record_the_command_cause() {
    for (child, explicit_override) in [(false, false), (true, false), (true, true)] {
        let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
        grpc.start_workflow_execution(Request::new(start_request("parent")))
            .await
            .unwrap();
        let task = legacy_poll(&grpc, false).await;
        let other = Some(TaskQueue {
            name: "other".into(),
            ..Default::default()
        });
        let (cmd, cause, message) = if child {
            (
                child_command(StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "child".into(),
                    workflow_type: start_request("child").workflow_type,
                    task_queue: other,
                    inherit_build_id: true,
                    versioning_override: explicit_override.then(|| RouteOverride {
                        r#override: Some(Route::AutoUpgrade(true)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                enums::WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                "BadStartChildExecutionAttributes: StartChildWorkflowExecution with UseCompatibleVersion cannot run on different task queue.",
            )
        } else {
            (
                continue_with_build(other),
                enums::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                "BadContinueAsNewAttributes: ContinueAsNew with UseCompatibleVersion cannot run on different task queue.",
            )
        };
        let error = grpc
            .respond_workflow_task_completed(Request::new(legacy_reply(
                task.task_token,
                true,
                vec![cmd],
            )))
            .await
            .unwrap_err();
        assert_eq!(refused(error), message);
        let history = child_test_history(&grpc, "parent").await;
        assert!(history.iter().any(|event| matches!(&event.attributes,
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed))
                if failed.cause == cause as i32 && failed.failure.as_ref().unwrap().message == message)));
    }
}

async fn poll_legacy_successor(
    grpc: &WorkflowServiceGrpc,
    inherited: bool,
) -> workflowservice::PollWorkflowTaskQueueResponse {
    // An unversioned first poll leaves only a source stamp. The
    // second continuation inherits the build assigned by the next poll.
    let polls: &[bool] = if inherited { &[false, true] } else { &[false] };
    for &versioned in polls {
        let task = legacy_poll(grpc, versioned).await;
        grpc.respond_workflow_task_completed(Request::new(legacy_reply(
            task.task_token,
            true,
            vec![continue_with_build(None)],
        )))
        .await
        .unwrap();
    }
    legacy_poll(grpc, true).await
}

async fn restore_without_worker_observations(
    store: &InMemoryStore,
    key: tokeira_types::RunKey,
) -> Arc<InMemoryStore> {
    let mut bytes = store.snapshot().await.unwrap();
    let trailer = tokeira_storage::memory::snapshot_trailer(&bytes);
    let offset = bytes.len() - trailer.len();
    let (magic, mut sections): (u32, Vec<(u32, Vec<u8>)>) = codec::decode(trailer).unwrap();
    assert_eq!(magic, SNAPSHOT_EXTENSION_MAGIC);
    let (_, runs) = sections
        .iter_mut()
        .find(|(tag, _)| *tag == RUN_STATE_EXTENSION_SECTION)
        .unwrap();
    let mut entries: Vec<(tokeira_types::RunKey, Vec<u8>)> = codec::decode(runs).unwrap();
    let (_, extension) = entries.iter_mut().find(|(run, _)| *run == key).unwrap();
    let (header, mut fields): (u32, Vec<(u32, Vec<u8>)>) = codec::decode(extension).unwrap();
    fields.retain(|(tag, _)| *tag != codec::WORKER_OBSERVATIONS_SECTION);
    fields.push((codec::WORKER_OBSERVATIONS_SECTION, vec![0xff]));
    *extension = codec::encode(&(header, fields)).unwrap();
    *runs = codec::encode(&entries).unwrap();
    bytes.truncate(offset);
    bytes.extend(codec::encode(&(SNAPSHOT_EXTENSION_MAGIC, sections)).unwrap());
    Arc::new(InMemoryStore::from_snapshot(&bytes).unwrap())
}

#[tokio::test]
#[allow(deprecated)] // A failed task reports its build through worker_version.
async fn speculative_failure_refuses_only_a_build_that_reset_can_assign() {
    for assigned in [true, false] {
        let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
        grpc.start_workflow_execution(Request::new(start_request("parent")))
            .await
            .unwrap();
        let first = if assigned {
            poll_legacy_successor(&grpc, false).await
        } else {
            legacy_poll(&grpc, false).await
        };
        grpc.respond_workflow_task_completed(Request::new(legacy_reply(
            first.task_token.clone(),
            assigned,
            vec![],
        )))
        .await
        .unwrap();
        let update = update_request(
            "parent",
            enums::UpdateWorkflowExecutionLifecycleStage::Accepted,
        );
        let task = tokio::select! {
            result = grpc.update_workflow_execution(Request::new(update)) => panic!("{result:?}"),
            task = legacy_poll(&grpc, assigned) => task,
        };
        let before = child_test_history(&grpc, "parent").await;
        let failure = |stamp| {
            Request::new(workflowservice::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: task.task_token.clone(),
                identity: "worker".into(),
                cause: enums::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure as i32,
                worker_version: Some(stamp),
                ..Default::default()
            })
        };
        let mut stamp = tokeira_proto::common::WorkerVersionStamp {
            build_id: "bad\0".into(),
            use_versioning: true,
        };
        if assigned {
            let mut previous = failure(stamp.clone());
            previous.get_mut().task_token = first.task_token;
            let status = grpc
                .respond_workflow_task_failed(previous)
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::NotFound, "{status}");
            let status = grpc
                .respond_workflow_task_failed(failure(stamp.clone()))
                .await
                .unwrap_err();
            assert_eq!(
                refused(status),
                "BuildId must not contain the NUL character (U+0000)."
            );
            assert_eq!(child_test_history(&grpc, "parent").await, before);
            stamp.use_versioning = false;
        }
        grpc.respond_workflow_task_failed(failure(stamp.clone()))
            .await
            .unwrap();
        let history = child_test_history(&grpc, "parent").await;
        let expected = assigned.then_some(stamp);
        assert!(history.iter().any(|event| event.event_id == task.started_event_id
            && matches!(&event.attributes, Some(Attributes::WorkflowTaskStartedEventAttributes(start))
                if start.worker_version == expected)));
    }
}

#[tokio::test]
async fn legacy_build_retry_and_buffered_query_survive_discarded_observations() {
    for inherited in [true, false] {
        let store = Arc::new(InMemoryStore::default());
        let grpc = build_grpc(store.clone()).await;
        grpc.start_workflow_execution(Request::new(start_request("parent")))
            .await
            .unwrap();
        let first = poll_legacy_successor(&grpc, inherited).await;
        let execution = first.workflow_execution.unwrap();
        grpc.respond_workflow_task_failed(Request::new(
            workflowservice::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: first.task_token,
                identity: "worker".into(),
                cause: enums::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure as i32,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let key = store
            .resolve_execution(&ExecutionRef {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                workflow_id: WorkflowId("parent".into()),
                run_id: None,
            })
            .await
            .unwrap()
            .unwrap();
        let restored = restore_without_worker_observations(&store, key).await;
        let LoadedRun::Existing(run) = restored.load_run(key).await.unwrap() else {
            panic!("missing successor")
        };
        assert_eq!(run.previous_started_event_id, 0);
        assert_eq!(run.assigned_build_id().unwrap().0, "b");
        assert_eq!(
            run.inherited_build_id.as_ref().map(|id| id.0.as_str()),
            inherited.then_some("b")
        );
        let grpc = build_grpc(restored.clone()).await;
        let retry = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            legacy_poll(&grpc, inherited),
        );
        if !inherited {
            // The source stamp sent the first poll to b, but that poll's
            // assignment alone leaves the retry on assignment rules. The
            // unversioned start counts a redirect and, having left b, turns
            // the retry into a normal attempt-1 task
            // (common/worker_versioning/worker_versioning.go:286-295,
            // service/history/workflow/mutable_state_impl.go:3671-3679 and
            // service/history/workflow/workflow_task_state_machine.go:664-683 @ v1.32.0).
            let retry = retry.await.expect("retry on the unversioned queue");
            assert_eq!(retry.workflow_execution, Some(execution));
            assert_eq!(retry.attempt, 1);
            let LoadedRun::Existing(run) = restored.load_run(key).await.unwrap() else {
                unreachable!()
            };
            assert_eq!(run.workflow_task_redirect_counter, 1);
            assert_eq!(run.assigned_build_id().unwrap().0, "b");
            continue;
        }
        let query = grpc.query_workflow(Request::new(workflowservice::QueryWorkflowRequest {
            namespace: "default".into(),
            execution: Some(execution.clone()),
            query: Some(WorkflowQuery {
                query_type: "read".into(),
                ..Default::default()
            }),
            ..Default::default()
        }));
        // Before a first completion the query rides the retry, so admit it
        // before polling (service/history/api/queryworkflow/api.go:154-178 @ v1.32.0).
        let worker = async {
            let retry = retry.await.expect("retry on inherited build b");
            assert_eq!(retry.workflow_execution, Some(execution));
            assert_eq!(retry.attempt, 2);
            assert_eq!(retry.queries.len(), 1);
            let (id, query) = retry.queries.into_iter().next().unwrap();
            assert_eq!(query.query_type, "read");
            let mut reply = legacy_reply(retry.task_token, true, vec![]);
            reply.query_results.insert(
                id,
                WorkflowQueryResult {
                    result_type: enums::QueryResultType::Answered as i32,
                    answer: Some(Default::default()),
                    ..Default::default()
                },
            );
            grpc.respond_workflow_task_completed(Request::new(reply))
                .await
                .unwrap();
        };
        let (answer, ()) = tokio::join!(biased; query, worker);
        assert!(answer.unwrap().into_inner().query_result.is_some());
        let LoadedRun::Existing(run) = restored.load_run(key).await.unwrap() else {
            unreachable!()
        };
        assert_eq!(run.inherited_build_id.unwrap().0, "b");
    }
}

#[tokio::test]
async fn legacy_build_reset_replays_the_start_and_the_versioned_poll() {
    for inherited in [false, true] {
        let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
        grpc.start_workflow_execution(Request::new(start_request("parent")))
            .await
            .unwrap();
        let task = poll_legacy_successor(&grpc, inherited).await;
        let base = task.workflow_execution.unwrap();
        grpc.respond_workflow_task_completed(Request::new(legacy_reply(
            task.task_token,
            true,
            vec![],
        )))
        .await
        .unwrap();
        let reset = grpc
            .reset_workflow_execution(Request::new(
                workflowservice::ResetWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: Some(base.clone()),
                    workflow_task_finish_event_id: task.started_event_id + 1,
                    request_id: "reset".into(),
                    reason: "replay through the poll".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(reset.run_id, base.run_id);
        let history = run_history(&grpc, "parent", &reset.run_id).await;
        let stamp = legacy_reply(Vec::new(), true, vec![]).worker_version_stamp;
        let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) =
            &history[0].attributes
        else {
            panic!("missing reset start")
        };
        let expected_id = if inherited { "b" } else { "" };
        let expected_source = if inherited { None } else { stamp.clone() };
        assert_eq!(start.inherited_build_id, expected_id);
        assert_eq!(start.source_version_stamp, expected_source);
        assert!(history.iter().any(|event| event.event_id == task.started_event_id
            && matches!(&event.attributes, Some(Attributes::WorkflowTaskStartedEventAttributes(start))
                if start.worker_version == stamp)));
        let fork = WorkflowExecution {
            workflow_id: "parent".into(),
            run_id: reset.run_id,
        };
        let info = grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: Some(fork.clone()),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap();
        assert_eq!(info.inherited_build_id, expected_id);
        assert_eq!(info.most_recent_worker_version_stamp, expected_source);
        assert_eq!(info.assigned_build_id, "b");
        // A retry of the first task still uses assignment rules unless
        // the ID was inherited (common/worker_versioning/worker_versioning.go:286-295 @ v1.32.0).
        assert_eq!(
            legacy_poll(&grpc, inherited).await.workflow_execution,
            Some(fork)
        );
    }
}

async fn check_inherited_stamp(
    grpc: &WorkflowServiceGrpc,
    store: &InMemoryStore,
    key: tokeira_types::RunKey,
) {
    let start = child_test_history(grpc, "parent").await;
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = &start[0].attributes
    else {
        panic!("missing start")
    };
    let expected = legacy_reply(Vec::new(), true, vec![]).worker_version_stamp;
    assert_eq!(start.source_version_stamp, expected);
    assert!(start.inherited_build_id.is_empty());
    let info = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(WorkflowExecution {
                    workflow_id: "parent".into(),
                    run_id: String::new(),
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap();
    assert_eq!(info.most_recent_worker_version_stamp, expected);
    assert!(info.assigned_build_id.is_empty() && info.inherited_build_id.is_empty());
    assert!(info.versioning_info.is_none());
    let task = legacy_poll(grpc, true).await;
    let LoadedRun::Existing(before) = store.load_run(key).await.unwrap() else {
        unreachable!()
    };
    assert_eq!(before.assigned_build_id().unwrap().0, "b");
    let pending = before.pending_workflow_task.as_ref().unwrap();
    assert_eq!(
        pending.target_deployment_version.as_ref().unwrap().build_id,
        "b"
    );
    assert_eq!(pending.target_revision_number, 0);
    let error = grpc
        .respond_workflow_task_completed(Request::new(legacy_reply(
            task.task_token.clone(),
            false,
            vec![],
        )))
        .await
        .unwrap_err();
    assert_eq!(
        refused(error),
        "Workflow using versioning must continue to use versioning."
    );
    assert_eq!(
        store.load_run(key).await.unwrap(),
        LoadedRun::Existing(before)
    );
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(task.task_token, true, vec![])))
        .await
        .unwrap();
}

#[tokio::test]
async fn legacy_build_continue_routes_and_rejects_opt_out_before_and_after_rebuild() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;
    let first = grpc
        .start_workflow_execution(Request::new(start_request("parent")))
        .await
        .unwrap()
        .into_inner();
    let task = legacy_poll(&grpc, false).await;
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(
        task.task_token,
        true,
        vec![continue_with_build(None)],
    )))
    .await
    .unwrap();
    let history = run_history(&grpc, "parent", &first.run_id).await;
    assert!(matches!(&history.last().unwrap().attributes,
        Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(close)) if close.inherit_build_id));
    let key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId("parent".into()),
            run_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    check_inherited_stamp(&grpc, &store, key).await;
    let LoadedRun::Existing(base) = store.load_run(key).await.unwrap() else {
        unreachable!()
    };
    let history = store.read_history_to_end(key, 0).await.unwrap();
    let prefix = &history[..2];
    assert!(matches!(
        prefix[1].kind,
        tokeira_kernel::HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    let mut rebuilt = tokeira_kernel::BasicKernel
        .replay_history_prefix(
            tokeira_kernel::ReplayContext {
                run_key: key,
                namespace_id: base.namespace_id,
                workflow_id: base.workflow_id.clone(),
                run_id: base.run_id,
                deployment: base.deployment,
                build_id: base.build_id,
                parent_run_key: None,
                parent_workflow_id: None,
                first_run_started_at: base.first_run_started_at,
            },
            prefix,
        )
        .unwrap();
    rebuilt.transition_seq = tokeira_types::TransitionSeq(1);
    let restored = Arc::new(InMemoryStore::default());
    restored
        .commit_transition(
            key,
            tokeira_kernel::Transition {
                expected_seq: tokeira_types::TransitionSeq::ZERO,
                next_state: rebuilt,
                history_events: prefix.iter().cloned().collect(),
                event_principals: [None, None].into_iter().collect(),
                workflow_task_heartbeat_timed_out: false,
                request_dedupe_ops: Default::default(),
                activity_ops: Default::default(),
                timer_ops: Default::default(),
                dispatch_ops: Default::default(),
                events_numbered_at_close: 0,
                growth_limits: None,
                current_run_seen: None,
            },
            tokeira_storage::WriteFence::Unfenced,
        )
        .await
        .unwrap();
    let grpc = build_grpc(restored.clone()).await;
    check_inherited_stamp(&grpc, &restored, key).await;
}

fn child_command(attrs: StartChildWorkflowExecutionCommandAttributes) -> Command {
    Command {
        command_type: enums::CommandType::StartChildWorkflowExecution as i32,
        attributes: Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(attrs)),
        ..Default::default()
    }
}

#[tokio::test]
async fn child_override_validation_follows_namespace_search_and_queue_checks() {
    for fault in [
        "namespace",
        "search",
        "nil-search",
        "predefined",
        "queue",
        "override",
    ] {
        let grpc = grpc_with_registered_attributes().await;
        grpc.start_workflow_execution(Request::new(start_request(fault)))
            .await
            .unwrap();
        let task = grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let before = child_test_history(&grpc, fault).await;
        let mut attrs = StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: start_request("child").workflow_type,
            versioning_override: Some(RouteOverride {
                r#override: Some(Route::OneTime(Default::default())),
                ..Default::default()
            }),
            ..Default::default()
        };
        match fault {
            "namespace" => attrs.namespace = "missing".into(),
            "search" => {
                attrs.search_attributes =
                    attributes(&[("Unregistered", typed(r#""a""#, "Keyword"))])
            }
            "nil-search" => attrs.search_attributes = attributes(&[("Unregistered", nil())]),
            "predefined" => {
                attrs.search_attributes = attributes(&[("BatcherUser", typed(r#""a""#, "Keyword"))])
            }
            "queue" => {
                attrs.task_queue = Some(TaskQueue {
                    name: "temporal-sys-per-ns-child".into(),
                    ..Default::default()
                })
            }
            _ => {}
        }
        let mut completion = RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: "worker".into(),
            commands: vec![child_command(attrs)],
            ..Default::default()
        };
        let status = grpc
            .respond_workflow_task_completed(Request::new(completion.clone()))
            .await
            .unwrap_err();
        let events = child_test_history(&grpc, fault).await;
        if fault == "namespace" {
            assert_eq!(status.code(), Code::NotFound);
            assert_eq!(status.message(), "Namespace missing is not found.");
            assert_eq!(events, before);
            completion.commands.clear();
            grpc.respond_workflow_task_completed(Request::new(completion))
                .await
                .unwrap();
            continue;
        }
        let message = refused(status);
        let failed = events
            .iter()
            .find_map(|event| match &event.attributes {
                Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
                _ => None,
            })
            .unwrap();
        let cause = if matches!(fault, "search" | "nil-search") {
            assert!(message.contains("Unregistered"), "{message}");
            enums::WorkflowTaskFailedCause::BadSearchAttributes
        } else {
            if fault == "queue" {
                assert!(
                    message.contains("invalid TaskQueue on StartChildWorkflowExecutionCommand"),
                    "{message}"
                );
            } else {
                assert_eq!(
                    message,
                    "BadStartChildExecutionAttributes: must provide target deployment version if override is one-time."
                );
            }
            enums::WorkflowTaskFailedCause::BadStartChildExecutionAttributes
        };
        assert_eq!(failed.cause, cause as i32);
        assert_eq!(failed.failure.as_ref().unwrap().message, message);
    }
}

// With a non-stalling in-memory store the single executor can park only
// after runnable reactivations finish, including checks that write nothing.
// notify_waiters leaves no permit from a park before the observed outcome.
fn deployment_test_runtime() -> (tokio::runtime::Runtime, Arc<Notify>) {
    let idle = Arc::new(Notify::new());
    let on_park = idle.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_park(move || on_park.notify_waiters())
        .build()
        .unwrap();
    (runtime, idle)
}

#[test]
fn concurrent_pinned_starts_reactivate_a_drained_version_once() {
    let (runtime, idle) = deployment_test_runtime();
    runtime.block_on(async {
        let (grpc, writes) = deployment_queues_observed(false).await;
        let grpc = Arc::new(grpc);
        tokeira_runtime::DeploymentRegistry::new(writes.store.clone(), Default::default())
            .apply_version_drainage(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                DeploymentName("d".into()),
                BuildId("b1".into()),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        let mut starts = tokio::task::JoinSet::new();
        for n in 0..32 {
            let grpc = grpc.clone();
            starts.spawn(async move {
                let mut start = start_request(&format!("pin-{n}"));
                start.versioning_override = Some(route_to("pinned", "b1"));
                grpc.start_workflow_execution(Request::new(start))
                    .await
                    .unwrap()
                    .into_inner()
                    .started
            });
        }
        while let Some(started) = starts.join_next().await {
            assert!(started.unwrap());
        }
        idle.notified().await;
        // The service clock can cross a membership expiry during these starts.
        // The registry burst test counts reads with a fixed clock. Only the
        // single transition to draining is independent of admission timing.
        assert_eq!(writes.writes.load(Ordering::Relaxed), 1);
        assert_eq!(
            deployment_status(&writes.store, "d", "b1").await,
            WorkerDeploymentVersionStatus::Draining
        );
    });
}

#[tokio::test(start_paused = true)]
async fn child_started_record_does_not_wait_for_reactivation() {
    let (grpc, writes) = deployment_queues_observed(true).await;
    grpc.start_workflow_execution(Request::new(start_request("parent")))
        .await
        .unwrap();
    let task = poll_workflow_on(&grpc, "b2", "parent").await;
    let command = child_command(StartChildWorkflowExecutionCommandAttributes {
        workflow_id: "child".into(),
        workflow_type: start_request("child").workflow_type,
        versioning_override: Some(route_to("one_time", "b1")),
        ..Default::default()
    });
    let child_task = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        complete_on(&grpc, task.task_token, "b2", vec![command], false).await;
        writes.draining.notified().await;
        poll_workflow_on(&grpc, "b1", "first child").await
    })
    .await
    .expect("the child's first task must be delivered while reactivation is stalled");
    assert_eq!(child_task.workflow_execution.unwrap().workflow_id, "child");
    assert!(
        child_test_history(&grpc, "parent")
            .await
            .iter()
            .any(|event| matches!(
                event.attributes,
                Some(Attributes::ChildWorkflowExecutionStartedEventAttributes(_))
            ))
    );
}

#[tokio::test(start_paused = true)]
async fn multi_operation_update_wait_is_independent_of_stalled_reactivation() {
    let (grpc, writes) = deployment_queues_observed(true).await;
    let mut start = start_request("multi-stalled");
    start.versioning_override = Some(route_to("pinned", "b1"));
    let call = multi_operation(
        &grpc,
        start,
        update_request(
            "multi-stalled",
            enums::UpdateWorkflowExecutionLifecycleStage::Completed,
        ),
    );
    let close = async {
        writes.draining.notified().await;
        terminate(&grpc, "multi-stalled").await;
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(call, close)
    })
    .await
    .expect("the update observes termination while the registry is still blocked");
    let statuses = multi_operation_statuses(&result.unwrap_err());
    assert_eq!(statuses[0].0, Code::Ok as i32);
    assert_ne!(statuses[1].0, Code::Ok as i32);
}

#[tokio::test(start_paused = true)]
async fn priority_only_update_reactivates_merged_pin_but_noop_does_not() {
    let (grpc, writes) = deployment_queues_observed(false).await;
    let mut start = start_request("priority-only");
    start.versioning_override = Some(route_to("pinned", "b1"));
    grpc.start_workflow_execution(Request::new(start))
        .await
        .unwrap();
    writes.draining.notified().await;
    let registry =
        tokeira_runtime::DeploymentRegistry::new(writes.store.clone(), Default::default());
    let update = workflowservice::UpdateWorkflowExecutionOptionsRequest {
        namespace: "default".into(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "priority-only".into(),
            run_id: String::new(),
        }),
        workflow_execution_options: Some(WorkflowExecutionOptions {
            priority: Some(Priority {
                priority_key: 2,
                ..Default::default()
            }),
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: vec!["priority".into()],
        }),
        identity: "client".into(),
    };
    for changed in [true, false] {
        registry
            .apply_version_drainage(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                DeploymentName("d".into()),
                BuildId("b1".into()),
                VersionDrainageStatus::Drained,
            )
            .await
            .unwrap();
        let before = child_test_history(&grpc, "priority-only").await;
        let result = grpc
            .update_workflow_execution_options(Request::new(update.clone()))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_options
            .unwrap();
        assert_eq!(result.versioning_override, Some(route_to("pinned", "b1")));
        assert_eq!(
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                writes.draining.notified()
            )
            .await
            .is_ok(),
            changed
        );
        let after = child_test_history(&grpc, "priority-only").await;
        assert_eq!(after.len(), before.len() + usize::from(changed));
        assert_eq!(
            deployment_status(&writes.store, "d", "b1").await,
            if changed {
                WorkerDeploymentVersionStatus::Draining
            } else {
                WorkerDeploymentVersionStatus::Drained
            }
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-worker-deployments, Property 7: child override outcome
    // A command either fails the task or initiates exactly one start with the recorded choice.
    #[test]
    fn child_override_outcome(
        form in prop::sample::select(vec!["absent", "pinned", "one_time", "unknown_pin", "auto", "deployment", "pinned_version", "missing_target", "missing_pin", "false_auto"]),
        member in any::<bool>(),
        cross_queue in any::<bool>(),
    ) {
        let (runtime, idle) = deployment_test_runtime();
        runtime.block_on(check_child_override(form, member, cross_queue, &idle));
    }
}

#[allow(deprecated)] // Check conversion of both deprecated pin representations on the wire.
async fn check_child_override(form: &str, member: bool, cross_queue: bool, idle: &Notify) {
    let (grpc, writes) = deployment_queues_observed(false).await;
    let mut start = start_request("parent");
    let inherited = route_to("pinned", "b2");
    start.versioning_override = Some(inherited.clone());
    grpc.start_workflow_execution(Request::new(start))
        .await
        .unwrap();
    let task = poll_workflow_on(&grpc, "b2", "parent").await;
    let wrong_queue = !member && cross_queue && !matches!(form, "absent" | "auto");
    let build = if member || wrong_queue {
        "b1"
    } else {
        "not-polled"
    };
    let mut expected_error = None;
    let choice = match form {
        "absent" => None,
        "auto" | "false_auto" => {
            if form == "false_auto" {
                expected_error = Some("auto-upgrade override must be true");
            }
            Some(RouteOverride {
                r#override: Some(Route::AutoUpgrade(form == "auto")),
                ..Default::default()
            })
        }
        "deployment" => Some(RouteOverride {
            behavior: enums::VersioningBehavior::Pinned as i32,
            deployment: Some(deployment::Deployment {
                series_name: "d".into(),
                build_id: build.into(),
            }),
            ..Default::default()
        }),
        "pinned_version" => Some(RouteOverride {
            behavior: enums::VersioningBehavior::Pinned as i32,
            pinned_version: format!("d.{build}"),
            ..Default::default()
        }),
        "missing_target" => {
            expected_error =
                Some("must provide target deployment version if override is one-time.");
            Some(RouteOverride {
                r#override: Some(Route::OneTime(Default::default())),
                ..Default::default()
            })
        }
        "missing_pin" => {
            expected_error = Some("must provide version if override is pinned.");
            Some(RouteOverride {
                r#override: Some(Route::Pinned(Default::default())),
                ..Default::default()
            })
        }
        _ => Some(route_to(form, build)),
    };
    let expected = match form {
        "deployment" | "pinned_version" => Some(route_to("pinned", build)),
        _ => choice.clone(),
    };
    let command = child_command(StartChildWorkflowExecutionCommandAttributes {
        workflow_id: "child".into(),
        workflow_type: start_request("child").workflow_type,
        task_queue: if wrong_queue {
            Some(TaskQueue {
                name: "other".into(),
                ..Default::default()
            })
        } else {
            queue()
        },
        inherit_build_id: !wrong_queue,
        versioning_override: choice,
        ..Default::default()
    });
    let response = grpc
        .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: "b2".into(),
            versioning_behavior: enums::VersioningBehavior::Pinned as i32,
            deployment_options: Some(worker_deployment_options("d", "b2")),
            commands: vec![command],
            ..Default::default()
        }))
        .await;
    if let Some(text) = expected_error {
        let message = format!("BadStartChildExecutionAttributes: {text}");
        assert_eq!(refused(response.unwrap_err()), message);
        let events = child_test_history(&grpc, "parent").await;
        assert!(!events.iter().any(|e| matches!(
            e.attributes,
            Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(_))
        )));
        let failure = events
            .iter()
            .find_map(|event| match &event.attributes {
                Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            failure.cause,
            enums::WorkflowTaskFailedCause::BadStartChildExecutionAttributes as i32
        );
        assert_eq!(failure.failure.as_ref().unwrap().message, message);
    } else {
        response.unwrap();
        // The parent schedules its next task on either outcome. Even if
        // the child wins the poll, its first task requires parent confirmation.
        poll_workflow_on(&grpc, "b2", "child outcome").await;
        let events = child_test_history(&grpc, "parent").await;
        let mut initiations = events.iter().filter_map(|event| match &event.attributes {
            Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(attrs)) => {
                Some(attrs)
            }
            _ => None,
        });
        let initiated = initiations.next().unwrap();
        assert_eq!(initiated.inherit_build_id, !wrong_queue);
        assert_eq!(initiated.versioning_override, expected);
        assert!(initiations.next().is_none());
        let failed = !member && !matches!(form, "absent" | "auto");
        let outcomes: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.attributes {
                Some(Attributes::StartChildWorkflowExecutionFailedEventAttributes(attrs)) => {
                    Some(Some(attrs.cause))
                }
                Some(Attributes::ChildWorkflowExecutionStartedEventAttributes(_)) => Some(None),
                _ => None,
            })
            .collect();
        assert_eq!(
            outcomes,
            [failed.then_some(
                enums::StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride as i32
            )]
        );
        if !failed {
            let history = child_test_history(&grpc, "child").await;
            let Some(Attributes::WorkflowExecutionStartedEventAttributes(started)) =
                &history[0].attributes
            else {
                panic!("missing start")
            };
            assert_eq!(started.versioning_override, expected.or(Some(inherited)));
            assert_eq!(
                started.inherited_pinned_version,
                (form == "absent").then(|| deployment_version("d", "b2"))
            );
            assert!(started.inherited_auto_upgrade_info.is_none());
            assert!(started.inherited_build_id.is_empty());
        }
    }
    let moved = member
        && matches!(
            form,
            "pinned" | "one_time" | "deployment" | "pinned_version"
        );
    idle.notified().await;
    assert_eq!(
        deployment_status(&writes.store, "d", "b1").await,
        if moved {
            WorkerDeploymentVersionStatus::Draining
        } else {
            WorkerDeploymentVersionStatus::Inactive
        }
    );
}

// An explicit child choice excludes the parent's pin. A one-time target
// clears on the first completion on that build, so the next task can move.
// service/history/transfer_queue_active_task_executor.go:949-966 and
// service/history/workflow/workflow_task_state_machine.go:1382-1390 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn explicit_child_overrides_take_precedence_and_a_one_time_target_clears() {
    for one_time in [false, true] {
        let service = build_service_with_deployments(
            Arc::new(InMemoryStore::default()),
            vec![ResolvedNamespace::default()],
            Arc::new(EmptyVisibilityApi),
            |runtime| runtime,
        )
        .await;
        let grpc = WorkflowServiceGrpc::new(service);
        for build in ["b1", "b2"] {
            let mut request = deployment_poll(build, QUEUE);
            request.set_timeout(std::time::Duration::from_secs(3));
            let empty = grpc
                .poll_workflow_task_queue(request)
                .await
                .unwrap()
                .into_inner();
            assert!(empty.task_token.is_empty());
        }
        grpc.set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "d".into(),
                build_id: "b2".into(),
                identity: "operator".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let (parent, first, choice) = if one_time {
            ("b2", "b1", route_to("one_time", "b1"))
        } else {
            (
                "b1",
                "b2",
                RouteOverride {
                    r#override: Some(Route::AutoUpgrade(true)),
                    ..Default::default()
                },
            )
        };
        let mut start = start_request("parent");
        start.versioning_override = Some(route_to("pinned", parent));
        grpc.start_workflow_execution(Request::new(start))
            .await
            .unwrap();
        let task = poll_workflow_on(&grpc, parent, "parent").await;
        let command = child_command(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: start_request("child").workflow_type,
            task_queue: queue(),
            versioning_override: Some(choice.clone()),
            ..Default::default()
        });
        grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: parent.into(),
            versioning_behavior: enums::VersioningBehavior::Pinned as i32,
            deployment_options: Some(worker_deployment_options("d", parent)),
            commands: vec![command],
            ..Default::default()
        }))
        .await
        .unwrap();
        let confirmation = poll_workflow_on(&grpc, parent, "child started").await;
        assert_eq!(
            confirmation.workflow_execution.unwrap().workflow_id,
            "parent"
        );
        let child = poll_workflow_on(&grpc, first, "first child").await;
        let execution = child.workflow_execution.unwrap();
        assert_eq!(execution.workflow_id, "child");
        let history = child_test_history(&grpc, "child").await;
        let Some(Attributes::WorkflowExecutionStartedEventAttributes(started)) =
            &history[0].attributes
        else {
            panic!("missing child start")
        };
        assert_eq!(started.versioning_override.as_ref(), Some(&choice));
        assert!(started.inherited_pinned_version.is_none());
        complete_on(&grpc, child.task_token, first, vec![], true).await;
        let next = poll_workflow_on(&grpc, "b2", "upgraded child").await;
        assert_eq!(next.workflow_execution.unwrap(), execution);
    }
}

#[tokio::test]
async fn one_time_start_returns_to_current_for_tasks_and_continue_as_new() {
    move_through_successor("one_time").await;
}

#[tokio::test]
async fn same_version_move_releases_start_pin_for_tasks_and_continue_as_new() {
    move_through_successor("pinned").await;
}

async fn move_through_successor(form: &str) {
    let (grpc, _) = deployment_queues().await;
    let mut start = start_request("move");
    start.versioning_override = Some(route_to(form, "b1"));
    let run = grpc
        .start_workflow_execution(Request::new(start))
        .await
        .unwrap()
        .into_inner();
    if form == "pinned" {
        update_route(&grpc, route_to("one_time", "b1")).await;
    }
    let first = poll_workflow_on(&grpc, "b1", "first").await;
    let schedule = schedule_on_deployment_queue();
    complete_on(&grpc, first.task_token, "b1", vec![schedule], true).await;
    let second = poll_workflow_on(&grpc, "b2", "second").await;
    assert_eq!(second.workflow_execution.unwrap().run_id, run.run_id);
    complete_on(&grpc, second.task_token, "b2", vec![], false).await;
    let activity = poll_current_activity(&grpc).await;
    grpc.respond_activity_task_completed(Request::new(
        workflowservice::RespondActivityTaskCompletedRequest {
            namespace: "default".into(),
            task_token: activity.task_token,
            identity: "b2".into(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let third = poll_workflow_on(&grpc, "b2", "third").await;
    complete_on(
        &grpc,
        third.task_token,
        "b2",
        vec![Command {
            command_type: enums::CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    Default::default(),
                ),
            ),
            ..Default::default()
        }],
        false,
    )
    .await;
    let next = poll_workflow_on(&grpc, "b2", "successor")
        .await
        .workflow_execution
        .unwrap();
    assert_eq!(next.workflow_id, "move");
    assert_ne!(next.run_id, run.run_id);
}

async fn poll_workflow_on(
    grpc: &WorkflowServiceGrpc,
    build: &str,
    stage: &str,
) -> workflowservice::PollWorkflowTaskQueueResponse {
    let task = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(),
            identity: build.into(),
            deployment_options: Some(worker_deployment_options("d", build)),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        !task.task_token.is_empty(),
        "{stage} workflow task for {build}"
    );
    task
}

async fn complete_on(
    grpc: &WorkflowServiceGrpc,
    task_token: Vec<u8>,
    build: &str,
    commands: Vec<Command>,
    force_create_new_workflow_task: bool,
) {
    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        namespace: "default".into(),
        task_token,
        identity: build.into(),
        versioning_behavior: enums::VersioningBehavior::AutoUpgrade as i32,
        deployment_options: Some(worker_deployment_options("d", build)),
        commands,
        force_create_new_workflow_task,
        ..Default::default()
    }))
    .await
    .unwrap();
}

fn schedule_on_deployment_queue() -> Command {
    Command {
        command_type: enums::CommandType::ScheduleActivityTask as i32,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: ACTIVITY.into(),
                activity_type: Some(ActivityType {
                    name: ACTIVITY.into(),
                }),
                task_queue: queue(),
                start_to_close_timeout: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

async fn poll_current_activity(
    grpc: &WorkflowServiceGrpc,
) -> workflowservice::PollActivityTaskQueueResponse {
    let activity = grpc
        .poll_activity_task_queue(worker_poll(workflowservice::PollActivityTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(),
            identity: "b2".into(),
            deployment_options: Some(worker_deployment_options("d", "b2")),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(activity.activity_id, ACTIVITY);
    activity
}

#[tokio::test]
async fn pending_activity_follows_current_after_a_one_time_move() {
    redirect_waiting_activity(true).await;
}

#[tokio::test]
async fn pending_activity_follows_an_options_update() {
    redirect_waiting_activity(false).await;
}

#[allow(deprecated)] // Describe also exposes the dotted version and two older message fields.
async fn redirect_waiting_activity(on_completion: bool) {
    let (grpc, store) = deployment_queues().await;
    let initial = if on_completion { "b2" } else { "b1" };
    let mut start = start_request("move");
    start.versioning_override = Some(route_to("pinned", initial));
    grpc.start_workflow_execution(Request::new(start))
        .await
        .unwrap();
    let key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId("move".into()),
            run_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    let first = poll_workflow_on(&grpc, initial, "initial").await;
    if on_completion {
        update_route(&grpc, route_to("one_time", "b1")).await;
    }
    complete_on(
        &grpc,
        first.task_token,
        initial,
        vec![schedule_on_deployment_queue()],
        false,
    )
    .await;
    let LoadedRun::Existing(before) = store.load_run(key).await.unwrap() else {
        panic!("missing run")
    };
    assert_eq!(before.effective_deployment().unwrap().build_id, "b1");
    let waiting = &before.activities[ACTIVITY];
    assert!(waiting.started_at.is_none());
    if on_completion {
        let moved = poll_workflow_on(&grpc, "b1", "move").await;
        complete_on(&grpc, moved.task_token, "b1", vec![], true).await;
    } else {
        update_route(&grpc, route_to("pinned", "b2")).await;
    }
    let LoadedRun::Existing(after) = store.load_run(key).await.unwrap() else {
        panic!("missing run")
    };
    let replacement = &after.activities[ACTIVITY];
    assert_eq!(replacement.stamp, waiting.stamp + 1);
    assert_eq!(replacement.schedule_event_id, waiting.schedule_event_id);
    assert_eq!(replacement.attempt, waiting.attempt);
    if on_completion {
        // A poll on b2 before its workflow task completes would initiate
        // a deployment transition and withhold the activity
        // (service/history/api/recordactivitytaskstarted/api.go:198-219,232-247 @ v1.32.0).
        let current = poll_workflow_on(&grpc, "b2", "current").await;
        complete_on(&grpc, current.task_token, "b2", vec![], false).await;
    }
    let task = poll_current_activity(&grpc).await;
    let described = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: task.workflow_execution.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let pending = &described.pending_activities[0];
    assert_eq!(
        pending.last_deployment_version,
        Some(deployment_version("d", "b2"))
    );
    assert_eq!(pending.last_worker_deployment_version, "d.b2");
    assert!(pending.last_deployment.is_none());
    assert!(pending.last_worker_version_stamp.is_none());
    assert!(pending.assigned_build_id.is_none());
    assert_eq!(
        task.workflow_execution.unwrap().run_id,
        after.run_id.0.to_string()
    );
}

/// A pinned override's version must be in the start's task queue, on every
/// path of StartWorkflowExecution and SignalWithStartWorkflowExecution, and
/// for SignalWithStart before the signal's size is checked; a pin made with
/// the deprecated deployment field is not checked
/// (common/worker_versioning/worker_versioning.go:71-84, 702-749, 751-805;
/// service/history/api/startworkflow/api.go:133-142;
/// service/history/api/signalwithstartworkflow/api.go:67-76;
/// service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:106-115
/// @ v1.32.0).
#[tokio::test]
async fn a_pinned_overrides_version_is_looked_for_in_the_task_queue() {
    let grpc = grpc_with_registered_attributes().await;
    let oversized = || {
        Some(Payloads {
            payloads: vec![Payload {
                data: vec![b'x'; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        })
    };
    let signal_with_start = |workflow_id: &str, form: Option<&str>, large_signal: bool| {
        let grpc = &grpc;
        let request = workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: workflow_id.into(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "validation".into(),
            }),
            task_queue: queue(),
            signal_name: "signal".into(),
            signal_input: if large_signal { oversized() } else { None },
            versioning_override: form.map(override_of),
            ..Default::default()
        };
        async move {
            grpc.signal_with_start_workflow_execution(Request::new(request))
                .await
                .map(tonic::Response::into_inner)
        }
    };
    let absent_version = |status: tonic::Status| {
        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        assert_eq!(status.message(), VERSION_NOT_IN_QUEUE);
    };

    assert_eq!(
        start_by(&grpc, StartPath::Start, start_request("running")).await,
        Ok(())
    );
    for form in ["pinned", "pinned_version", "unknown_pin", "one_time"] {
        // Where a run would start, and where the call would use a running
        // workflow.
        for (workflow_id, conflict) in [
            ("absent", enums::WorkflowIdConflictPolicy::Unspecified),
            ("running", enums::WorkflowIdConflictPolicy::UseExisting),
        ] {
            let mut start = start_request(workflow_id);
            start.versioning_override = Some(override_of(form));
            start.workflow_id_conflict_policy = conflict as i32;
            absent_version(
                grpc.start_workflow_execution(Request::new(start))
                    .await
                    .expect_err(form),
            );
            // Before the signal's size.
            for large_signal in [false, true] {
                absent_version(
                    signal_with_start(workflow_id, Some(form), large_signal)
                        .await
                        .expect_err(form),
                );
            }
        }
        assert_eq!(describe_run(&grpc, "absent").await, Err(Code::NotFound));
    }

    // The deprecated deployment form is not looked for: the signal's size
    // answers, and without that fault the call is accepted.
    for workflow_id in ["deployment-signal", "running"] {
        let status = signal_with_start(workflow_id, Some("deployment"), true)
            .await
            .expect_err("the signal is too large");
        assert_eq!(refused(status), "Blob data size exceeds limit.");
    }
    assert_eq!(
        describe_run(&grpc, "deployment-signal").await,
        Err(Code::NotFound)
    );
    assert!(
        signal_with_start("deployment-signal", Some("deployment"), false)
            .await
            .expect("accepted")
            .started
    );
    let mut start = start_request("deployment-start");
    start.versioning_override = Some(override_of("deployment"));
    assert!(
        grpc.start_workflow_execution(Request::new(start))
            .await
            .expect("accepted")
            .into_inner()
            .started
    );
    // With no override the signal's size is still checked on both paths.
    for workflow_id in ["no-override", "running"] {
        let status = signal_with_start(workflow_id, None, true)
            .await
            .expect_err("the signal is too large");
        assert_eq!(refused(status), "Blob data size exceeds limit.");
    }
}

/// ExecuteMultiOperation looks for the start's pinned version as history
/// does when it prepares the start: the refusal is the start operation's,
/// after its input's fault, and is not made where the call uses a running
/// workflow (service/history/api/multioperation/api.go:183-233, 344-352;
/// service/history/api/startworkflow/api.go:119-142 @ v1.32.0). The clock
/// starts paused: no worker takes an applied update, so its wait runs out on
/// the test's clock.
#[tokio::test(start_paused = true)]
async fn a_multi_operation_looks_for_the_pinned_version_where_it_checks_the_start() {
    let grpc = grpc_with_registered_attributes().await;
    let accepted = enums::UpdateWorkflowExecutionLifecycleStage::Accepted;
    let pinned = |workflow_id: &str, conflict: enums::WorkflowIdConflictPolicy, form: &str| {
        let mut start = start_request(workflow_id);
        start.versioning_override = Some(override_of(form));
        start.workflow_id_conflict_policy = conflict as i32;
        start
    };
    let unspecified = enums::WorkflowIdConflictPolicy::Unspecified;
    let aborted = (
        Code::Aborted as i32,
        "Operation was aborted.".to_owned(),
        vec![
            "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted".to_owned(),
        ],
    );

    // The status a start on its own is refused with.
    let alone = grpc
        .start_workflow_execution(Request::new(pinned("alone", unspecified, "pinned")))
        .await
        .expect_err("refused");
    assert_eq!(alone.code(), Code::FailedPrecondition);
    assert_eq!(alone.message(), VERSION_NOT_IN_QUEUE);

    assert_eq!(
        start_by(&grpc, StartPath::Start, start_request("running")).await,
        Ok(())
    );
    let (running_run, _) = describe_run(&grpc, "running").await.unwrap();

    for form in ["pinned", "pinned_version", "unknown_pin", "one_time"] {
        // The paths that check the start: no workflow, and a running one
        // that the conflict policy does not use or would terminate.
        for (workflow_id, conflict) in [
            ("absent", unspecified),
            ("running", enums::WorkflowIdConflictPolicy::Fail),
            (
                "running",
                enums::WorkflowIdConflictPolicy::TerminateExisting,
            ),
        ] {
            let status = multi_operation(
                &grpc,
                pinned(workflow_id, conflict, form),
                update_request(workflow_id, accepted),
            )
            .await
            .expect_err(form);
            assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
            let statuses = multi_operation_statuses(&status);
            assert_eq!(statuses.len(), 2);
            assert_eq!(
                (statuses[0].0, statuses[0].1.as_str()),
                (Code::FailedPrecondition as i32, VERSION_NOT_IN_QUEUE),
                "{form} {workflow_id} {conflict:?}"
            );
            assert_eq!(statuses[1], aborted);
        }
        assert_eq!(describe_run(&grpc, "absent").await, Err(Code::NotFound));
        assert_eq!(
            describe_run(&grpc, "running").await,
            Ok((running_run.clone(), RUNNING))
        );

        // The input's fault answers first.
        let mut both = pinned("absent", unspecified, form);
        both.input = Some(Payloads {
            payloads: vec![Payload {
                data: vec![b'x'; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        });
        let status = multi_operation(&grpc, both, update_request("absent", accepted))
            .await
            .expect_err(form);
        assert_eq!(
            multi_operation_start_error(&status),
            "Blob data size exceeds limit."
        );

        // USE_EXISTING on the running workflow: the update is applied and
        // the version is not looked for.
        let mut update = update_request("running", accepted);
        update
            .request
            .as_mut()
            .unwrap()
            .meta
            .as_mut()
            .unwrap()
            .update_id = form.into();
        let applied = multi_operation(
            &grpc,
            pinned(
                "running",
                enums::WorkflowIdConflictPolicy::UseExisting,
                form,
            ),
            update,
        )
        .await
        .unwrap_or_else(|status| panic!("{form}: the update is applied: {status:?}"));
        let Some(
            workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(
                start,
            ),
        ) = applied.responses[0].response.clone()
        else {
            panic!("the first response is the start's");
        };
        assert!(!start.started);
        assert_eq!(start.run_id, running_run);
    }

    // The deprecated deployment form is not looked for: the call starts.
    let started = multi_operation(
        &grpc,
        pinned("deployment", unspecified, "deployment"),
        update_request("deployment", accepted),
    )
    .await
    .expect("started");
    let Some(workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(
        start,
    )) = started.responses[0].response.clone()
    else {
        panic!("the first response is the start's");
    };
    assert!(start.started);
}

/// The runtime's Worker Deployment API, except that every pinned version
/// counts as present in its task queue and each reactivation the service
/// asks for is recorded.
struct RecordingDeployments {
    inner: Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
    reactivated: Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

#[async_trait]
impl tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi for RecordingDeployments {
    async fn create_worker_deployment(
        &self,
        req: tokeira_runtime::CreateDeployment,
    ) -> tokeira_edge::EdgeResult<
        tokeira_edge::workflow_service::DeploymentMutationOutcome<tokeira_runtime::DeploymentView>,
    > {
        self.inner.create_worker_deployment(req).await
    }

    async fn describe_worker_deployment(
        &self,
        key: tokeira_storage::DeploymentKey,
    ) -> tokeira_edge::EdgeResult<tokeira_runtime::DeploymentView> {
        self.inner.describe_worker_deployment(key).await
    }

    async fn worker_deployment_exists(
        &self,
        key: tokeira_storage::DeploymentKey,
    ) -> tokeira_edge::EdgeResult<bool> {
        self.inner.worker_deployment_exists(key).await
    }

    async fn delete_worker_deployment(
        &self,
        req: tokeira_runtime::DeleteDeployment,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner.delete_worker_deployment(req).await
    }

    async fn list_worker_deployments(
        &self,
        req: tokeira_runtime::ListDeployments,
    ) -> tokeira_edge::EdgeResult<tokeira_runtime::DeploymentPage> {
        self.inner.list_worker_deployments(req).await
    }

    async fn create_worker_deployment_version(
        &self,
        req: tokeira_runtime::CreateVersion,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner.create_worker_deployment_version(req).await
    }

    async fn describe_worker_deployment_version(
        &self,
        req: tokeira_runtime::DescribeVersion,
    ) -> tokeira_edge::EdgeResult<tokeira_runtime::VersionView> {
        self.inner.describe_worker_deployment_version(req).await
    }

    async fn delete_worker_deployment_version(
        &self,
        req: tokeira_runtime::DeleteVersion,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner.delete_worker_deployment_version(req).await
    }

    async fn set_worker_deployment_current_version(
        &self,
        req: tokeira_runtime::SetCurrent,
    ) -> tokeira_edge::EdgeResult<
        tokeira_edge::workflow_service::DeploymentMutationOutcome<
            tokeira_runtime::SetCurrentOutcome,
        >,
    > {
        self.inner.set_worker_deployment_current_version(req).await
    }

    async fn set_worker_deployment_ramping_version(
        &self,
        req: tokeira_runtime::SetRamping,
    ) -> tokeira_edge::EdgeResult<
        tokeira_edge::workflow_service::DeploymentMutationOutcome<
            tokeira_runtime::SetRampingOutcome,
        >,
    > {
        self.inner.set_worker_deployment_ramping_version(req).await
    }

    async fn update_worker_deployment_version_compute_config(
        &self,
        req: tokeira_runtime::UpdateComputeConfig,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner
            .update_worker_deployment_version_compute_config(req)
            .await
    }

    async fn validate_worker_deployment_version_compute_config(
        &self,
        req: tokeira_runtime::ValidateComputeConfig,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner
            .validate_worker_deployment_version_compute_config(req)
            .await
    }

    async fn update_worker_deployment_version_metadata(
        &self,
        req: tokeira_runtime::UpdateMetadata,
    ) -> tokeira_edge::EdgeResult<tokeira_runtime::VersionMetadataView> {
        self.inner
            .update_worker_deployment_version_metadata(req)
            .await
    }

    async fn set_worker_deployment_manager(
        &self,
        req: tokeira_runtime::SetManager,
    ) -> tokeira_edge::EdgeResult<
        tokeira_edge::workflow_service::DeploymentMutationOutcome<
            tokeira_runtime::SetManagerOutcome,
        >,
    > {
        self.inner.set_worker_deployment_manager(req).await
    }

    async fn register_polled_deployment(
        &self,
        req: tokeira_runtime::RegisterPolledDeployment,
        poll_deadline: tokio::time::Instant,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner
            .register_polled_deployment(req, poll_deadline)
            .await
    }

    async fn apply_version_drainage(
        &self,
        namespace_id: NamespaceId,
        deployment_name: tokeira_storage::DeploymentName,
        build_id: tokeira_storage::BuildId,
        status: tokeira_storage::VersionDrainageStatus,
    ) -> tokeira_edge::EdgeResult<()> {
        self.inner
            .apply_version_drainage(namespace_id, deployment_name, build_id, status)
            .await
    }

    async fn task_queue_versioning(
        &self,
        namespace_id: NamespaceId,
        task_queue: String,
        queue_type: tokeira_storage::DeploymentTaskQueueType,
    ) -> tokeira_edge::EdgeResult<Option<tokeira_runtime::TaskQueueVersioningView>> {
        self.inner
            .task_queue_versioning(namespace_id, task_queue, queue_type)
            .await
    }

    async fn validate_pinned_workflow_version(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: String,
        _deployment_name: String,
        _build_id: String,
    ) -> tokeira_edge::EdgeResult<tokeira_runtime::VersionReactivation> {
        Ok(tokeira_runtime::VersionReactivation::Observed(37))
    }

    fn reactivate_pinned_version(
        &self,
        _namespace_id: NamespaceId,
        deployment_name: String,
        build_id: String,
        reactivation: tokeira_runtime::VersionReactivation,
    ) {
        assert_eq!(
            reactivation,
            tokeira_runtime::VersionReactivation::Observed(37)
        );
        self.reactivated
            .lock()
            .unwrap()
            .push((deployment_name, build_id));
    }
}

/// A service that records the reactivations it asks for, and the record.
async fn grpc_recording_reactivations() -> (
    WorkflowServiceGrpc,
    Arc<std::sync::Mutex<Vec<(String, String)>>>,
) {
    let reactivated = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = reactivated.clone();
    let grpc = build_grpc_with_deployments(
        Arc::new(InMemoryStore::default()),
        vec![ResolvedNamespace::default()],
        Arc::new(EmptyVisibilityApi),
        move |inner| Arc::new(RecordingDeployments { inner, reactivated }),
    )
    .await;
    (grpc, record)
}

/// A start pinned to version `build` of `absent-deployment`.
fn pinned_start(workflow_id: &str, build: &str) -> workflowservice::StartWorkflowExecutionRequest {
    let mut start = start_request(workflow_id);
    let mut pinned = override_of("pinned");
    if let Some(
        tokeira_proto::public::temporal::api::workflow::v1::versioning_override::Override::Pinned(
            pin,
        ),
    ) = pinned.r#override.as_mut()
    {
        pin.version.as_mut().unwrap().build_id = build.into();
    }
    start.versioning_override = Some(pinned);
    start
}

/// The same pin made with the deprecated `deployment` field, which no task
/// queue check stands before (common/worker_versioning/worker_versioning.go:831-836 @ v1.32.0).
#[allow(deprecated)]
fn deployment_pinned_start(
    workflow_id: &str,
    build: &str,
) -> workflowservice::StartWorkflowExecutionRequest {
    let mut start = start_request(workflow_id);
    let mut pinned = override_of("deployment");
    pinned.deployment.as_mut().unwrap().build_id = build.into();
    start.versioning_override = Some(pinned);
    start
}

fn reactivation(build: &str) -> (String, String) {
    ("absent-deployment".to_owned(), build.to_owned())
}

/// StartWorkflowExecution reactivates its pinned version only where it
/// starts a run: a new workflow, a running one terminated and replaced, or a
/// closed one reused; not a running workflow it uses, a repeated request ID
/// or a refused start
/// (service/history/api/startworkflow/api.go:212-217, 224 @ v1.32.0).
#[tokio::test]
async fn a_start_reactivates_its_pinned_version_only_where_it_starts_a_run() {
    let (grpc, reactivated) = grpc_recording_reactivations().await;
    let taken = || std::mem::take(&mut *reactivated.lock().unwrap());
    let send = |start: workflowservice::StartWorkflowExecutionRequest| {
        let grpc = &grpc;
        async move {
            grpc.start_workflow_execution(Request::new(start))
                .await
                .map(tonic::Response::into_inner)
        }
    };

    // A brand-new run.
    let mut first = pinned_start("workflow", "new");
    first.request_id = "first-start".into();
    let started = send(first).await.expect("started");
    assert!(started.started);
    assert_eq!(taken(), vec![reactivation("new")]);

    // USE_EXISTING on the running workflow.
    let mut existing = pinned_start("workflow", "use-existing");
    existing.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
    let used = send(existing).await.expect("the running workflow is used");
    assert!(!used.started);
    assert_eq!(used.run_id, started.run_id);
    assert_eq!(taken(), vec![]);

    // The request ID the run was started with.
    let mut repeated = pinned_start("workflow", "repeated");
    repeated.request_id = "first-start".into();
    let deduplicated = send(repeated).await.expect("deduplicated");
    assert_eq!(deduplicated.run_id, started.run_id);
    assert_eq!(taken(), vec![]);

    // A start the conflict policy refuses.
    let status = send(pinned_start("workflow", "refused"))
        .await
        .expect_err("already running");
    assert_eq!(status.code(), Code::AlreadyExists);
    assert_eq!(taken(), vec![]);

    // TERMINATE_EXISTING starts a run.
    let mut replacing = pinned_start("workflow", "replacing");
    replacing.workflow_id_conflict_policy =
        enums::WorkflowIdConflictPolicy::TerminateExisting as i32;
    let replaced = send(replacing).await.expect("replaced");
    assert!(replaced.started);
    assert_ne!(replaced.run_id, started.run_id);
    assert_eq!(taken(), vec![reactivation("replacing")]);

    // A closed run reused starts one too.
    terminate(&grpc, "workflow").await;
    let reused = send(pinned_start("workflow", "reused"))
        .await
        .expect("reused");
    assert!(reused.started);
    assert_eq!(taken(), vec![reactivation("reused")]);
}

/// SignalWithStartWorkflowExecution reactivates its pinned version only
/// where it starts a run, not where it signals a running workflow
/// (service/history/api/signalwithstartworkflow/api.go:91-93 @ v1.32.0).
#[tokio::test]
async fn a_signal_with_start_reactivates_its_pinned_version_only_where_it_starts_a_run() {
    let (grpc, reactivated) = grpc_recording_reactivations().await;
    let taken = || std::mem::take(&mut *reactivated.lock().unwrap());
    let send = |build: &str| {
        let grpc = &grpc;
        let start = pinned_start("workflow", build);
        async move {
            grpc.signal_with_start_workflow_execution(Request::new(
                workflowservice::SignalWithStartWorkflowExecutionRequest {
                    namespace: start.namespace,
                    workflow_id: start.workflow_id,
                    workflow_type: start.workflow_type,
                    task_queue: start.task_queue,
                    signal_name: "signal".into(),
                    versioning_override: start.versioning_override,
                    ..Default::default()
                },
            ))
            .await
            .map(tonic::Response::into_inner)
        }
    };

    let started = send("started").await.expect("started");
    assert!(started.started);
    assert_eq!(taken(), vec![reactivation("started")]);

    let signalled = send("signalled").await.expect("signalled");
    assert!(!signalled.started);
    assert_eq!(signalled.run_id, started.run_id);
    assert_eq!(taken(), vec![]);

    // A closed run reused starts a run.
    terminate(&grpc, "workflow").await;
    let reused = send("reused").await.expect("started");
    assert!(reused.started);
    assert_eq!(taken(), vec![reactivation("reused")]);
}

/// The start of ExecuteMultiOperation reactivates its pinned version as soon
/// as it has started a run, whatever becomes of the update, and not where
/// the call uses a running workflow
/// (service/history/api/startworkflow/api.go:212-217, 224;
/// service/history/api/multioperation/api.go:183-233 @ v1.32.0). The clock
/// starts paused: no worker takes an applied update, so its wait runs out on
/// the test's clock.
#[tokio::test(start_paused = true)]
async fn a_multi_operation_reactivates_its_pinned_version_only_where_it_starts_a_run() {
    let store = Arc::new(InMemoryStore::default());
    let registry = tokeira_runtime::DeploymentRegistry::new(store.clone(), Default::default());
    for build in ["started", "use-existing", "update-failed"] {
        registry
            .register_polled_deployment(tokeira_runtime::RegisterPolledDeployment {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                deployment_name: DeploymentName("absent-deployment".into()),
                build_id: BuildId(build.into()),
                task_queue: QUEUE.into(),
                task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
                identity: build.into(),
            })
            .await
            .unwrap();
    }
    let (grpc, writes) = observe_deployment_writes(store.clone(), false).await;
    let accepted = enums::UpdateWorkflowExecutionLifecycleStage::Accepted;
    let completed = enums::UpdateWorkflowExecutionLifecycleStage::Completed;
    let start_response = |response: workflowservice::ExecuteMultiOperationResponse| match response
        .responses[0]
        .response
        .clone()
    {
        Some(
            workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(
                start,
            ),
        ) => start,
        _ => panic!("the first response is the start's"),
    };

    // Started, and the update applied.
    let started = start_response(
        multi_operation(
            &grpc,
            deployment_pinned_start("workflow", "started"),
            update_request("workflow", accepted),
        )
        .await
        .expect("started"),
    );
    assert!(started.started);
    writes.draining.notified().await;
    assert_eq!(
        deployment_status(&store, "absent-deployment", "started").await,
        WorkerDeploymentVersionStatus::Draining
    );

    // USE_EXISTING on the running workflow.
    let mut existing = deployment_pinned_start("workflow", "use-existing");
    existing.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
    let mut update = update_request("workflow", accepted);
    update
        .request
        .as_mut()
        .unwrap()
        .meta
        .as_mut()
        .unwrap()
        .update_id = "second".into();
    let used = start_response(
        multi_operation(&grpc, existing, update)
            .await
            .expect("the running workflow is used"),
    );
    assert!(!used.started);
    assert_eq!(used.run_id, started.run_id);
    assert_eq!(
        deployment_status(&store, "absent-deployment", "use-existing").await,
        WorkerDeploymentVersionStatus::Inactive
    );

    // Started, and the update then fails: the workflow is terminated while
    // the call waits for the update to complete.
    let call = multi_operation(
        &grpc,
        deployment_pinned_start("failing", "update-failed"),
        update_request("failing", completed),
    );
    let close = async {
        writes.draining.notified().await;
        terminate(&grpc, "failing").await;
    };
    let (outcome, ()) = tokio::join!(call, close);
    let status = outcome.expect_err("the update fails");
    let statuses = multi_operation_statuses(&status);
    assert_eq!(statuses[0].0, Code::Ok as i32, "{statuses:?}");
    assert_ne!(statuses[1].0, Code::Ok as i32, "{statuses:?}");
    assert_ne!(statuses[1].0, Code::Aborted as i32, "{statuses:?}");
    assert_eq!(
        deployment_status(&store, "absent-deployment", "update-failed").await,
        WorkerDeploymentVersionStatus::Draining
    );
}

#[tokio::test]
async fn repeated_start_of_a_closed_run_ignores_changed_continuation_fields() {
    let grpc = grpc_with_registered_attributes().await;
    let history_length = |grpc: &WorkflowServiceGrpc| {
        let grpc = grpc.clone();
        async move {
            let info = grpc
                .describe_workflow_execution(Request::new(
                    workflowservice::DescribeWorkflowExecutionRequest {
                        namespace: "default".into(),
                        execution: Some(WorkflowExecution {
                            workflow_id: "closed".into(),
                            run_id: String::new(),
                        }),
                    },
                ))
                .await
                .expect("described")
                .into_inner()
                .workflow_execution_info
                .expect("workflow info");
            (
                info.execution.expect("execution").run_id,
                info.status,
                info.history_length,
            )
        }
    };
    let repeat = |with_failure: bool| {
        let mut start = start_request("closed");
        start.request_id = "first-start".into();
        if with_failure {
            start.continued_failure = Some(Failure::default());
        }
        start
    };

    let first = grpc
        .start_workflow_execution(Request::new(repeat(false)))
        .await
        .expect("started")
        .into_inner();
    terminate(&grpc, "closed").await;
    let closed = history_length(&grpc).await;
    assert_eq!(closed.0, first.run_id);
    assert_eq!(closed.1, enums::WorkflowExecutionStatus::Terminated as i32);

    // The repeat without the field, then with it: the same answer.
    let plain = grpc
        .start_workflow_execution(Request::new(repeat(false)))
        .await
        .expect("deduplicated")
        .into_inner();
    assert_eq!(plain.run_id, first.run_id);
    assert_eq!(
        plain.status,
        enums::WorkflowExecutionStatus::Terminated as i32
    );
    let with_field = grpc
        .start_workflow_execution(Request::new(repeat(true)))
        .await
        .expect("deduplicated, not refused")
        .into_inner();
    assert_eq!(with_field, plain);
    assert_eq!(history_length(&grpc).await, closed);

    let mut other = repeat(true);
    other.request_id = "second-start".into();
    let fresh = grpc
        .start_workflow_execution(Request::new(other))
        .await
        .unwrap()
        .into_inner();
    assert!(fresh.started);
    assert_ne!(fresh.run_id, first.run_id);
}
