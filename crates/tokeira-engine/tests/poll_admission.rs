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
    common::{WorkerVersionCapabilities, WorkerVersionStamp, WorkflowType},
    enums::{
        BuildIdTaskReachability, CommandType, DescribeTaskQueueMode, ResourceExhaustedCause,
        ResourceExhaustedScope, TaskQueueKind, TaskQueueType, WorkerVersioningMode,
    },
    public::temporal::api::{
        command::v1::{
            Command, ContinueAsNewWorkflowExecutionCommandAttributes, command::Attributes,
        },
        deployment::v1::{WorkerDeploymentOptions, WorkerDeploymentVersion},
        errordetails::v1::ResourceExhaustedFailure,
    },
    taskqueue::{TaskQueue, TaskQueueVersionSelection},
    workflow::{
        VersioningOverride,
        versioning_override::{Override, PinnedOverride, PinnedOverrideBehavior},
    },
    workflowservice::{
        CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
        DeleteWorkerDeploymentVersionRequest, DeleteWorkerDeploymentVersionResponse,
        DescribeTaskQueueRequest, DescribeTaskQueueResponse,
        DescribeWorkerDeploymentVersionRequest, DescribeWorkerDeploymentVersionResponse,
        PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollNexusTaskQueueRequest,
        PollNexusTaskQueueResponse, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse,
        SetWorkerDeploymentCurrentVersionRequest, SetWorkerDeploymentCurrentVersionResponse,
        SetWorkerDeploymentRampingVersionRequest, SetWorkerDeploymentRampingVersionResponse,
        StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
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

fn deployment_version(build: &str) -> WorkerDeploymentVersion {
    WorkerDeploymentVersion {
        deployment_name: "orders".into(),
        build_id: build.into(),
    }
}

async fn version_queues(
    endpoint: &TemporalEndpoint,
    build: &str,
    report: bool,
) -> Result<DescribeWorkerDeploymentVersionResponse, Status> {
    try_call(
        endpoint,
        "DescribeWorkerDeploymentVersion",
        DescribeWorkerDeploymentVersionRequest {
            namespace: NAMESPACE.into(),
            deployment_version: Some(deployment_version(build)),
            report_task_queue_stats: report,
            ..Default::default()
        },
    )
    .await
}

async fn register_version(endpoint: &TemporalEndpoint, queue: &str, build: &str) -> Result<()> {
    let mut poll = workflow_poll(queue, build);
    poll.deployment_options = Some(WorkerDeploymentOptions {
        deployment_name: "orders".into(),
        build_id: build.into(),
        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
    });
    let registered = async {
        loop {
            match version_queues(endpoint, build, false).await {
                Ok(info) if !info.version_task_queues.is_empty() => {
                    assert!(info.version_task_queues[0].stats.is_none());
                    return Ok(());
                }
                Err(error) if error.code() != Code::NotFound => return Err(error.into()),
                _ => tokio::task::yield_now().await,
            }
        }
    };
    tokio::select! {
        result = try_call::<_, PollWorkflowTaskQueueResponse>(endpoint, "PollWorkflowTaskQueue", poll) => bail!("poll finished before registration: {result:?}"),
        result = tokio::time::timeout(STEP, registered) => result?,
    }
}

// Exercise the deprecated enhanced selection and verify legacy fields stay absent.
#[allow(deprecated)]
#[tokio::test]
async fn enhanced_describe_selects_versions_and_types_even_without_tasks() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let mut req = DescribeTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: task_queue("empty"),
        api_mode: DescribeTaskQueueMode::Enhanced as i32,
        report_stats: true,
        include_task_queue_status: true,
        ..Default::default()
    };
    let defaults: DescribeTaskQueueResponse =
        try_call(&endpoint, "DescribeTaskQueue", req.clone()).await?;
    assert_eq!(defaults.versions_info.len(), 1);
    assert_eq!(defaults.versions_info[""].types_info.len(), 2);
    req.versions = Some(TaskQueueVersionSelection::default());
    let empty: DescribeTaskQueueResponse =
        try_call(&endpoint, "DescribeTaskQueue", req.clone()).await?;
    assert!(empty.versions_info.is_empty());
    req.versions = Some(TaskQueueVersionSelection {
        build_ids: vec!["orders:blue".into(), "orders:blue".into(), String::new()],
        unversioned: true,
        ..Default::default()
    });
    let activity = TaskQueueType::Activity as i32;
    let nexus = TaskQueueType::Nexus as i32;
    req.task_queue_types = vec![activity, nexus];
    for report in [false, true] {
        req.report_stats = report;
        let response: DescribeTaskQueueResponse =
            try_call(&endpoint, "DescribeTaskQueue", req.clone()).await?;
        assert!(response.stats.is_none() && response.stats_by_priority_key.is_empty());
        assert!(response.task_queue_status.is_none() && response.config.is_none());
        assert_eq!(response.versions_info.len(), 2);
        for id in ["", "orders:blue"] {
            let version = &response.versions_info[id];
            assert_eq!(version.task_reachability, 0);
            assert_eq!(version.types_info.len(), 2);
            for kind in [activity, nexus] {
                let stats = version.types_info[&kind].stats.as_ref();
                assert_eq!(
                    stats.map(|s| s.approximate_backlog_count),
                    report.then_some(0)
                );
            }
        }
    }
    engine.shutdown().await?;
    Ok(())
}

// Reads the deprecated enhanced fields, which are the only per-version pollers.
#[allow(deprecated)]
#[tokio::test]
async fn a_waiting_nexus_worker_shows_on_its_version_and_keeps_it() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let options = WorkerDeploymentOptions {
        deployment_name: "orders".into(),
        build_id: "blue".into(),
        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
    };
    let poll = PollNexusTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: task_queue("nexus"),
        identity: "worker".into(),
        deployment_options: Some(options.clone()),
        ..Default::default()
    };
    let nexus = TaskQueueType::Nexus as i32;
    let describes = async {
        let version = loop {
            match version_queues(&endpoint, "blue", true).await {
                Ok(info) if !info.version_task_queues.is_empty() => break info,
                Err(error) if error.code() != Code::NotFound => return Err(error.into()),
                _ => tokio::task::yield_now().await,
            }
        };
        assert_eq!(version.version_task_queues.len(), 1);
        assert_eq!(version.version_task_queues[0].r#type, nexus);
        assert!(version.version_task_queues[0].stats.is_some());

        let basic = DescribeTaskQueueRequest {
            namespace: NAMESPACE.into(),
            task_queue: task_queue("nexus"),
            task_queue_type: nexus,
            report_stats: true,
            ..Default::default()
        };
        let default: DescribeTaskQueueResponse =
            try_call(&endpoint, "DescribeTaskQueue", basic.clone()).await?;
        assert_eq!(default.pollers.len(), 1);
        assert_eq!(default.pollers[0].identity, "worker");
        assert_eq!(default.pollers[0].deployment_options, Some(options));
        assert_eq!(default.stats.unwrap().approximate_backlog_count, 0);

        let enhanced: DescribeTaskQueueResponse = try_call(
            &endpoint,
            "DescribeTaskQueue",
            DescribeTaskQueueRequest {
                api_mode: DescribeTaskQueueMode::Enhanced as i32,
                versions: Some(TaskQueueVersionSelection {
                    build_ids: vec!["orders.blue".into()],
                    unversioned: true,
                    ..Default::default()
                }),
                report_pollers: true,
                task_queue_types: vec![nexus],
                ..basic
            },
        )
        .await?;
        assert_eq!(enhanced.versions_info.len(), 2);
        assert!(
            enhanced.versions_info[""].types_info[&nexus]
                .pollers
                .is_empty()
        );
        assert_eq!(
            enhanced.versions_info["orders:blue"].types_info[&nexus].pollers,
            default.pollers
        );

        let refused = try_call::<_, DeleteWorkerDeploymentVersionResponse>(
            &endpoint,
            "DeleteWorkerDeploymentVersion",
            DeleteWorkerDeploymentVersionRequest {
                namespace: NAMESPACE.into(),
                deployment_version: Some(deployment_version("blue")),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        assert!(refused.message().contains("active pollers"), "{refused:?}");
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = try_call::<_, PollNexusTaskQueueResponse>(&endpoint, "PollNexusTaskQueue", poll) => bail!("poll finished before the describes: {result:?}"),
        result = tokio::time::timeout(STEP, describes) => result??,
    }
    engine.shutdown().await?;
    Ok(())
}

// The deprecated enhanced fields expose the unversioned remainder directly.
#[allow(deprecated)]
#[tokio::test]
async fn describes_share_unpinned_work_once_per_version() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let queue = "version-stats";
    for build in ["blue", "green"] {
        register_version(&endpoint, queue, build).await?;
    }
    for i in 0..21 {
        let _: StartWorkflowExecutionResponse = try_call(
            &endpoint,
            "StartWorkflowExecution",
            StartWorkflowExecutionRequest {
                namespace: NAMESPACE.into(),
                workflow_id: format!("order-{i}"),
                workflow_type: Some(WorkflowType {
                    name: "order".into(),
                }),
                task_queue: task_queue(queue),
                request_id: format!("start-{i}"),
                versioning_override: (i == 0).then(|| VersioningOverride {
                    r#override: Some(Override::Pinned(PinnedOverride {
                        behavior: PinnedOverrideBehavior::Pinned as i32,
                        version: Some(deployment_version("blue")),
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await?;
    }
    let workflow = TaskQueueType::Workflow as i32;
    for (current, ramp, pct, expected) in [
        ("", "", 0.0, [20, 1, 0]),
        ("", "green", 30.0, [14, 1, 6]),
        ("blue", "green", 30.0, [0, 15, 6]),
        ("blue", "", 20.0, [4, 17, 0]),
    ] {
        if pct == 30.0 && current == "blue" {
            let _: SetWorkerDeploymentCurrentVersionResponse = try_call(
                &endpoint,
                "SetWorkerDeploymentCurrentVersion",
                SetWorkerDeploymentCurrentVersionRequest {
                    namespace: NAMESPACE.into(),
                    deployment_name: "orders".into(),
                    build_id: current.into(),
                    identity: "operator".into(),
                    ..Default::default()
                },
            )
            .await?;
        } else if pct > 0.0 {
            let _: SetWorkerDeploymentRampingVersionResponse = try_call(
                &endpoint,
                "SetWorkerDeploymentRampingVersion",
                SetWorkerDeploymentRampingVersionRequest {
                    namespace: NAMESPACE.into(),
                    deployment_name: "orders".into(),
                    build_id: ramp.into(),
                    percentage: pct,
                    identity: "operator".into(),
                    ..Default::default()
                },
            )
            .await?;
        }
        let basic = DescribeTaskQueueRequest {
            namespace: NAMESPACE.into(),
            task_queue: task_queue(queue),
            report_stats: true,
            ..Default::default()
        };
        let family: DescribeTaskQueueResponse =
            try_call(&endpoint, "DescribeTaskQueue", basic.clone()).await?;
        assert_eq!(family.stats.unwrap().approximate_backlog_count, 21);
        assert_eq!(
            family.stats_by_priority_key[&3].approximate_backlog_count,
            21
        );
        let enhanced: DescribeTaskQueueResponse = try_call(
            &endpoint,
            "DescribeTaskQueue",
            DescribeTaskQueueRequest {
                api_mode: DescribeTaskQueueMode::Enhanced as i32,
                versions: Some(TaskQueueVersionSelection {
                    build_ids: vec![
                        "orders:blue".into(),
                        "orders.blue".into(),
                        "orders:green".into(),
                    ],
                    unversioned: true,
                    ..Default::default()
                }),
                report_pollers: true,
                task_queue_types: vec![workflow],
                ..basic
            },
        )
        .await?;
        assert_eq!(enhanced.versions_info.len(), 3);
        for (id, count) in ["", "orders:blue", "orders:green"]
            .into_iter()
            .zip(expected)
        {
            let info = &enhanced.versions_info[id].types_info[&workflow];
            let stats = info.stats.as_ref().unwrap();
            assert_eq!(stats.approximate_backlog_count, count, "{id} at {pct}%");
            assert_eq!(
                stats.approximate_backlog_age.unwrap() == Default::default(),
                count == 0
            );
            if let Some((_, build)) = id.split_once(':') {
                assert_eq!(info.pollers.len(), 1);
                assert_eq!(info.pollers[0].identity, build);
                let version = version_queues(&endpoint, build, true).await?;
                let entry = &version.version_task_queues[0];
                assert_eq!(entry.r#type, workflow);
                assert_eq!(
                    entry.stats.as_ref().unwrap().approximate_backlog_count,
                    count
                );
                assert_eq!(
                    entry
                        .stats_by_priority_key
                        .get(&3)
                        .map_or(0, |s| s.approximate_backlog_count),
                    count
                );
            } else {
                assert!(info.pollers.is_empty());
            }
        }
    }
    engine.shutdown().await?;
    Ok(())
}

// Old-style build IDs only exist in the deprecated versioning fields.
#[allow(deprecated)]
async fn poll_and_complete(
    endpoint: &TemporalEndpoint,
    queue: &str,
    build_id: &str,
    versioned_poll: bool,
    command_type: Option<CommandType>,
) -> Result<()> {
    let mut poll = workflow_poll(queue, "legacy");
    poll.worker_version_capabilities = versioned_poll.then(|| WorkerVersionCapabilities {
        build_id: build_id.into(),
        use_versioning: true,
        ..Default::default()
    });
    let task: PollWorkflowTaskQueueResponse =
        tokio::time::timeout(STEP, try_call(endpoint, "PollWorkflowTaskQueue", poll)).await??;
    let commands = command_type.map(|command_type| Command {
        command_type: command_type as i32,
        attributes: Some(match command_type {
            CommandType::ContinueAsNewWorkflowExecution => {
                Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    ContinueAsNewWorkflowExecutionCommandAttributes {
                        inherit_build_id: true,
                        ..Default::default()
                    },
                )
            }
            _ => Attributes::CompleteWorkflowExecutionCommandAttributes(Default::default()),
        }),
        ..Default::default()
    });
    let _: RespondWorkflowTaskCompletedResponse = try_call(
        endpoint,
        "RespondWorkflowTaskCompleted",
        RespondWorkflowTaskCompletedRequest {
            namespace: NAMESPACE.into(),
            task_token: task.task_token,
            identity: "legacy".into(),
            commands: commands.into_iter().collect(),
            worker_version_stamp: Some(WorkerVersionStamp {
                build_id: build_id.into(),
                use_versioning: true,
            }),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

// Runs with old-style build IDs answer for them. A run pinned to a deployment
// version is recorded as `pinned:`, which no reachability query looks for, so
// a version that is current and has an open run must not come out unreachable
// (service/matching/reachability.go:233-277 and
// common/worker_versioning/worker_versioning.go:91-113 @ v1.32.0).
#[allow(deprecated)]
#[tokio::test]
async fn reachability_covers_build_ids_and_never_a_deployment_version() -> Result<()> {
    let engine = start_engine(None).await?;
    let endpoint = engine.endpoint();
    let queue = "reachability";
    register_version(&endpoint, queue, "blue").await?;
    let start = |id: &str, pinned: bool| StartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: id.into(),
        workflow_type: Some(WorkflowType {
            name: "order".into(),
        }),
        task_queue: task_queue(queue),
        request_id: id.into(),
        versioning_override: pinned.then(|| VersioningOverride {
            r#override: Some(Override::Pinned(PinnedOverride {
                behavior: PinnedOverrideBehavior::Pinned as i32,
                version: Some(deployment_version("blue")),
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    // One run of 1.0.3 completes. The run that continues with 2.0 stays open.
    let _: StartWorkflowExecutionResponse =
        try_call(&endpoint, "StartWorkflowExecution", start("closed", false)).await?;
    poll_and_complete(
        &endpoint,
        queue,
        "1.0.3",
        false,
        Some(CommandType::CompleteWorkflowExecution),
    )
    .await?;
    let _: StartWorkflowExecutionResponse =
        try_call(&endpoint, "StartWorkflowExecution", start("open", false)).await?;
    poll_and_complete(
        &endpoint,
        queue,
        "2.0",
        false,
        Some(CommandType::ContinueAsNewWorkflowExecution),
    )
    .await?;
    poll_and_complete(&endpoint, queue, "2.0", true, None).await?;
    let _: StartWorkflowExecutionResponse =
        try_call(&endpoint, "StartWorkflowExecution", start("pinned", true)).await?;
    let _: SetWorkerDeploymentCurrentVersionResponse = try_call(
        &endpoint,
        "SetWorkerDeploymentCurrentVersion",
        SetWorkerDeploymentCurrentVersionRequest {
            namespace: NAMESPACE.into(),
            deployment_name: "orders".into(),
            build_id: "blue".into(),
            identity: "operator".into(),
            ..Default::default()
        },
    )
    .await?;

    // Visibility follows the runs. An answer read too early would be kept.
    for query in [
        "BuildIds = 'versioned:1.0.3' AND ExecutionStatus = 'Completed'",
        "BuildIds = 'assigned:2.0' AND ExecutionStatus = 'Running'",
        "BuildIds = 'pinned:orders:blue' AND ExecutionStatus = 'Running'",
    ] {
        let visible = async {
            loop {
                let counted: CountWorkflowExecutionsResponse = try_call(
                    &endpoint,
                    "CountWorkflowExecutions",
                    CountWorkflowExecutionsRequest {
                        namespace: NAMESPACE.into(),
                        query: query.into(),
                    },
                )
                .await?;
                if counted.count == 1 {
                    return Ok::<_, Status>(());
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(STEP, visible)
            .await
            .with_context(|| format!("no run for {query}"))??;
    }

    let described: DescribeTaskQueueResponse = try_call(
        &endpoint,
        "DescribeTaskQueue",
        DescribeTaskQueueRequest {
            namespace: NAMESPACE.into(),
            task_queue: task_queue(queue),
            api_mode: DescribeTaskQueueMode::Enhanced as i32,
            versions: Some(TaskQueueVersionSelection {
                build_ids: ["1.0.3", "1.0.4", "2.0", "orders.blue", "orders.gone"]
                    .map(str::to_owned)
                    .into(),
                unversioned: true,
                ..Default::default()
            }),
            report_task_reachability: true,
            ..Default::default()
        },
    )
    .await?;
    let answers: Vec<_> = described
        .versions_info
        .iter()
        .map(|(id, version)| (id.as_str(), version.task_reachability()))
        .collect();
    assert_eq!(
        answers,
        [
            ("", BuildIdTaskReachability::Reachable),
            ("1.0.3", BuildIdTaskReachability::ClosedWorkflowsOnly),
            ("1.0.4", BuildIdTaskReachability::Unreachable),
            ("2.0", BuildIdTaskReachability::Reachable),
            // The version polls no activities, so the activity queue doesn't
            // know the older spelling. The deployment's name still gives it
            // away, as it does for a version that nobody has polled with.
            ("orders.blue", BuildIdTaskReachability::Unspecified),
            ("orders.gone", BuildIdTaskReachability::Unspecified),
            ("orders:blue", BuildIdTaskReachability::Unspecified),
        ]
    );

    // Asked for alone, the older spelling has an entry of its own even where
    // the queue knows the version. The version's types are under its newer name
    // (service/matching/matching_engine.go:1473-1489,1551-1585 @ v1.32.0).
    let workflow = TaskQueueType::Workflow as i32;
    let alone: DescribeTaskQueueResponse = try_call(
        &endpoint,
        "DescribeTaskQueue",
        DescribeTaskQueueRequest {
            namespace: NAMESPACE.into(),
            task_queue: task_queue(queue),
            api_mode: DescribeTaskQueueMode::Enhanced as i32,
            versions: Some(TaskQueueVersionSelection {
                build_ids: vec!["orders.blue".into()],
                ..Default::default()
            }),
            task_queue_types: vec![workflow],
            report_task_reachability: true,
            ..Default::default()
        },
    )
    .await?;
    let entries: Vec<_> = alone
        .versions_info
        .iter()
        .map(|(id, version)| {
            let types: Vec<_> = version.types_info.keys().copied().collect();
            (id.as_str(), types, version.task_reachability())
        })
        .collect();
    assert_eq!(
        entries,
        [
            ("orders.blue", vec![], BuildIdTaskReachability::Unspecified),
            (
                "orders:blue",
                vec![workflow],
                BuildIdTaskReachability::Unspecified
            ),
        ]
    );
    engine.shutdown().await?;
    Ok(())
}
