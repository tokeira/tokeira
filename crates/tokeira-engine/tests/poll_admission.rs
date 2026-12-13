//! Task-poll admission through the in-process gRPC endpoint on the in-memory store
//! (`load-driven-admission`, Requirement 6).
//!
//! With `emergency.cap_poll_admission = 1`, a task poll that arrives while one is open is
//! refused at once, whatever its kind, with RESOURCE_EXHAUSTED and a
//! `ResourceExhaustedFailure` of cause CONCURRENT_LIMIT and scope NAMESPACE: the shape of
//! `ErrNamespaceCountLimitServerBusy`
//! (`common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`). The open poll's place
//! frees when it ends. Without the cap, no task poll is refused for the number open.

use std::time::Duration;

use anyhow::{Context as _, Result, bail, ensure};
use http::{HeaderMap, HeaderValue};
use prost::Message as _;
use tokeira_engine::{Engine, InProcessGrpcRequest, TemporalEndpoint, TokeiraConfig};
use tokeira_proto::{
    common::WorkflowType,
    enums::{ResourceExhaustedCause, ResourceExhaustedScope, TaskQueueKind},
    public::temporal::api::errordetails::v1::ResourceExhaustedFailure,
    taskqueue::TaskQueue,
    workflowservice::{
        DescribeTaskQueueRequest, DescribeTaskQueueResponse, PollActivityTaskQueueRequest,
        PollActivityTaskQueueResponse, PollNexusTaskQueueRequest, PollNexusTaskQueueResponse,
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse, StartWorkflowExecutionRequest,
        StartWorkflowExecutionResponse,
    },
};
use tokio::task::JoinHandle;
use tonic::{Code, Status};

const WORKFLOW_SERVICE: &str = "temporal.api.workflowservice.v1.WorkflowService";
const NAMESPACE: &str = "default";
/// Bounds every wait so a broken build fails rather than hangs. An admitted poll parks
/// for 59 s on its 70 s deadline, so an answer inside this bound is an answer at once.
const STEP: Duration = Duration::from_secs(20);

/// `google.rpc.Status`, which the status details carry.
#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

async fn try_call<Req, Resp>(
    endpoint: &TemporalEndpoint,
    rpc: &str,
    request: Req,
) -> std::result::Result<Resp, Status>
where
    Req: prost::Message,
    Resp: prost::Message + Default,
{
    // A task poll carries the 70-second deadline Temporal's Go SDK gives one: the edge
    // refuses a task poll without a deadline.
    let mut headers = HeaderMap::new();
    if rpc.starts_with("Poll") {
        headers.insert("grpc-timeout", HeaderValue::from_static("70S"));
    }
    let response = endpoint
        .call(InProcessGrpcRequest {
            service: WORKFLOW_SERVICE.to_owned(),
            rpc: rpc.to_owned(),
            headers,
            proto: request.encode_to_vec().into(),
        })
        .await?;
    Resp::decode(response.proto.as_slice()).map_err(|error| Status::internal(error.to_string()))
}

fn task_queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

fn workflow_poll(queue: &str, identity: &str) -> PollWorkflowTaskQueueRequest {
    PollWorkflowTaskQueueRequest {
        namespace: NAMESPACE.to_owned(),
        task_queue: task_queue(queue),
        identity: identity.to_owned(),
        ..Default::default()
    }
}

fn spawn_workflow_poll(
    endpoint: &TemporalEndpoint,
    queue: &str,
    identity: &str,
) -> JoinHandle<std::result::Result<PollWorkflowTaskQueueResponse, Status>> {
    let endpoint = endpoint.clone();
    let request = workflow_poll(queue, identity);
    tokio::spawn(async move { try_call(&endpoint, "PollWorkflowTaskQueue", request).await })
}

/// Wait until every identity in `identities` shows as a workflow poller on `queue`. The
/// edge records a poller only once the gate has admitted its poll.
async fn wait_for_pollers(endpoint: &TemporalEndpoint, queue: &str, identities: &[String]) {
    let wait = async {
        loop {
            let described: DescribeTaskQueueResponse = try_call(
                endpoint,
                "DescribeTaskQueue",
                DescribeTaskQueueRequest {
                    namespace: NAMESPACE.to_owned(),
                    task_queue: task_queue(queue),
                    ..Default::default()
                },
            )
            .await
            .expect("describe task queue");
            if identities.iter().all(|identity| {
                described
                    .pollers
                    .iter()
                    .any(|poller| &poller.identity == identity)
            }) {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(STEP, wait)
        .await
        .unwrap_or_else(|_| panic!("pollers {identities:?} on {queue} never showed"));
}

fn expect_concurrent_limit(status: &Status) -> Result<()> {
    ensure!(
        status.code() == Code::ResourceExhausted
            && status.message() == "too many concurrent long polls",
        "expected the concurrent-limit refusal, got {status:?}"
    );
    let details = RpcStatus::decode(status.details())?.details;
    let [detail] = details.as_slice() else {
        bail!("expected one detail, got {details:?}");
    };
    ensure!(
        detail.type_url
            == "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure",
        "detail {}",
        detail.type_url
    );
    let failure = ResourceExhaustedFailure::decode(detail.value.as_slice())?;
    ensure!(
        failure.cause == ResourceExhaustedCause::ConcurrentLimit as i32
            && failure.scope == ResourceExhaustedScope::Namespace as i32,
        "detail {failure:?}"
    );
    Ok(())
}

async fn start_engine(cap_poll_admission: Option<u32>) -> Result<Engine> {
    let mut config = TokeiraConfig::default();
    config.emergency.cap_poll_admission = cap_poll_admission;
    Engine::start_with_config(config).await
}

#[tokio::test]
async fn a_poll_over_the_emergency_cap_is_refused_at_once() -> Result<()> {
    let engine = start_engine(Some(1)).await?;
    let endpoint = engine.endpoint();

    let open = spawn_workflow_poll(&endpoint, "capped", "first");
    wait_for_pollers(&endpoint, "capped", &["first".to_owned()]).await;

    // Polls of the other two kinds, on another queue, count against the same place.
    let activity = tokio::time::timeout(
        STEP,
        try_call::<_, PollActivityTaskQueueResponse>(
            &endpoint,
            "PollActivityTaskQueue",
            PollActivityTaskQueueRequest {
                namespace: NAMESPACE.to_owned(),
                task_queue: task_queue("other"),
                identity: "second".to_owned(),
                ..Default::default()
            },
        ),
    )
    .await
    .context("the activity poll waited for admission")?;
    expect_concurrent_limit(&activity.expect_err("the activity poll is refused"))?;
    let nexus = tokio::time::timeout(
        STEP,
        try_call::<_, PollNexusTaskQueueResponse>(
            &endpoint,
            "PollNexusTaskQueue",
            PollNexusTaskQueueRequest {
                namespace: NAMESPACE.to_owned(),
                task_queue: task_queue("other"),
                identity: "third".to_owned(),
                ..Default::default()
            },
        ),
    )
    .await
    .context("the Nexus poll waited for admission")?;
    expect_concurrent_limit(&nexus.expect_err("the Nexus poll is refused"))?;

    // The open poll ends with a task, which frees its place for the next poll.
    let _: StartWorkflowExecutionResponse = try_call(
        &endpoint,
        "StartWorkflowExecution",
        StartWorkflowExecutionRequest {
            namespace: NAMESPACE.to_owned(),
            workflow_id: "poll-admission".to_owned(),
            workflow_type: Some(WorkflowType {
                name: "poll-admission".to_owned(),
            }),
            task_queue: task_queue("capped"),
            request_id: "poll-admission-start".to_owned(),
            ..Default::default()
        },
    )
    .await?;
    let task = tokio::time::timeout(STEP, open)
        .await
        .context("the open poll never got its task")??
        .map_err(|status| anyhow::anyhow!("the open poll failed: {status:?}"))?;
    ensure!(!task.task_token.is_empty(), "the open poll got a task");

    let next = spawn_workflow_poll(&endpoint, "capped", "after");
    wait_for_pollers(&endpoint, "capped", &["after".to_owned()]).await;
    ensure!(!next.is_finished(), "the next poll is admitted and parked");

    next.abort();
    engine.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn without_a_cap_no_poll_is_refused_for_the_number_open() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();

    let identities: Vec<String> = (0..64).map(|index| format!("worker-{index}")).collect();
    let polls: Vec<_> = identities
        .iter()
        .map(|identity| spawn_workflow_poll(&endpoint, "uncapped", identity))
        .collect();
    wait_for_pollers(&endpoint, "uncapped", &identities).await;
    for (identity, poll) in identities.iter().zip(&polls) {
        ensure!(
            !poll.is_finished(),
            "{identity}'s poll is admitted and parked"
        );
    }

    for poll in polls {
        poll.abort();
    }
    engine.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn workflow_poll_reports_recent_rates_only_when_requested() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let queue = "rates";
    let _: StartWorkflowExecutionResponse = try_call(
        &endpoint,
        "StartWorkflowExecution",
        StartWorkflowExecutionRequest {
            namespace: NAMESPACE.to_owned(),
            workflow_id: "measure-dispatch".to_owned(),
            workflow_type: Some(WorkflowType {
                name: "measure".to_owned(),
            }),
            task_queue: task_queue(queue),
            request_id: "start".to_owned(),
            ..Default::default()
        },
    )
    .await?;
    let mut poll = workflow_poll(queue, "worker");
    poll.poller_group_id = "ignored".into();
    let task: PollWorkflowTaskQueueResponse =
        tokio::time::timeout(STEP, try_call(&endpoint, "PollWorkflowTaskQueue", poll)).await??;
    assert!(!task.task_token.is_empty());
    assert!(task.poller_groups_info.is_none());
    assert!(task.poller_group_id.is_empty());
    let mut request = DescribeTaskQueueRequest {
        namespace: NAMESPACE.to_owned(),
        task_queue: task_queue(queue),
        ..Default::default()
    };
    let quiet: DescribeTaskQueueResponse =
        try_call(&endpoint, "DescribeTaskQueue", request.clone()).await?;
    assert!(quiet.stats.is_none());
    assert!(quiet.stats_by_priority_key.is_empty());
    // The deprecated status still requires an explicit request.
    #[allow(deprecated)]
    let status = quiet.task_queue_status;
    assert!(status.is_none());
    request.report_stats = true;
    let response: DescribeTaskQueueResponse =
        try_call(&endpoint, "DescribeTaskQueue", request).await?;
    let stats = response.stats.context("expected workflow stats")?;
    assert_eq!(stats.approximate_backlog_count, 0);
    assert!(stats.tasks_add_rate > 0.0 && stats.tasks_dispatch_rate > 0.0);
    assert!(!stats.rate_limiting_active);
    assert_eq!(response.stats_by_priority_key[&3], stats);
    engine.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_commands_and_partition_errors_reach_the_caller_verbatim() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let commands = |name: &str| {
        Some(TaskQueue {
            kind: TaskQueueKind::WorkerCommands as i32,
            name: name.to_owned(),
            ..Default::default()
        })
    };
    let err = try_call::<_, PollActivityTaskQueueResponse>(
        &endpoint,
        "PollActivityTaskQueue",
        PollActivityTaskQueueRequest {
            namespace: NAMESPACE.to_owned(),
            task_queue: commands("wc"),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "worker-commands partitions must have nexus task type, got: Activity. base name: wc"
    );
    let err = try_call::<_, PollNexusTaskQueueResponse>(
        &endpoint,
        "PollNexusTaskQueue",
        PollNexusTaskQueueRequest {
            namespace: NAMESPACE.to_owned(),
            task_queue: commands("/_sys/wc/2"),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "worker-commands partitions cannot have non-zero partition ID. base name: wc"
    );
    let mut request = DescribeTaskQueueRequest {
        namespace: NAMESPACE.to_owned(),
        task_queue: task_queue("/_sys/foo/1"),
        ..Default::default()
    };
    let _: DescribeTaskQueueResponse =
        try_call(&endpoint, "DescribeTaskQueue", request.clone()).await?;
    request.report_stats = true;
    let err = try_call::<_, DescribeTaskQueueResponse>(&endpoint, "DescribeTaskQueue", request)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "DescribeTaskQueue stats are only supported for the root partition"
    );
    engine.shutdown().await?;
    Ok(())
}
