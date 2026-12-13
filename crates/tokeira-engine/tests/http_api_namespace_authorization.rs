//! Temporal's public HTTP API reaches the schedule and Worker Deployment
//! handlers through the same admission as gRPC: a route the policy refuses is
//! `403` with nothing created, and an allowed one is authorized once, for the
//! call's own API and namespace.
//!
//! The harness fallback authenticator is process-global, so this lives in its
//! own test binary.

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use bytes::Bytes;
use http::HeaderMap;
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokeira_auth::{AuthPrincipal, Claims};
use tokeira_edge::{Action, Authenticator, EdgeError, EdgeResult};
use tokeira_engine::{
    TokeiradHandle,
    harness::{self, HarnessHooks},
};
use tokeira_proto::workflowservice::{
    DescribeScheduleRequest, DescribeWorkerDeploymentRequest,
    workflow_service_client::WorkflowServiceClient,
};
use tonic::Code;

/// Records each authorization the edge asks for and decides by one switch.
#[derive(Debug, Default)]
struct RecordingPolicy {
    deny: AtomicBool,
    calls: Mutex<Vec<(String, Option<String>)>>,
}

impl RecordingPolicy {
    fn take(&self) -> Vec<(String, Option<String>)> {
        std::mem::take(
            &mut *self
                .calls
                .lock()
                .expect("no recorder panics while holding the lock"),
        )
    }
}

#[async_trait]
impl Authenticator for RecordingPolicy {
    async fn authenticate(&self, _headers: &HeaderMap) -> EdgeResult<Option<Claims>> {
        Ok(None)
    }

    async fn authorize(
        &self,
        _claims: Option<&Claims>,
        action: Action,
        namespace_name: Option<&str>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        self.calls
            .lock()
            .expect("no recorder panics while holding the lock")
            .push((
                action.api_name().to_owned(),
                namespace_name.map(str::to_owned),
            ));
        if self.deny.load(Ordering::SeqCst) {
            Err(EdgeError::PermissionDenied {
                message: "Request unauthorized.".to_owned(),
                reason: None,
            })
        } else {
            Ok(None)
        }
    }
}

/// One HTTP/1 JSON POST; returns the status and the decoded body.
async fn post(addr: SocketAddr, path: &str, body: &Value) -> Result<(u16, Value)> {
    let request = http::Request::post(path)
        .header("host", addr.to_string())
        .header("content-type", "application/json")
        .header("connection", "close")
        .body(Full::new(Bytes::from(serde_json::to_vec(body)?)))?;
    let stream = tokio::net::TcpStream::connect(addr).await?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    let driver = tokio::spawn(connection);
    let response = sender
        .send_request(request)
        .await
        .context("HTTP/1 request failed")?;
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await?.to_bytes();
    driver.abort();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).context("HTTP API reply is not JSON")?
    };
    Ok((status, body))
}

fn api_name(method: &str) -> String {
    format!("/temporal.api.workflowservice.v1.WorkflowService/{method}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_api_schedule_and_deployment_routes_are_authorized() -> Result<()> {
    let policy = Arc::new(RecordingPolicy::default());
    harness::install(HarnessHooks {
        fallback_grpc_authenticator: Some(policy.clone()),
        ..Default::default()
    });
    let tokeirad = TokeiradHandle::start_in_memory("127.0.0.1:0".parse()?).await?;
    let addr = tokeirad.bound_addr();
    let mut grpc = WorkflowServiceClient::connect(format!("http://{addr}")).await?;

    let schedule_path = "/api/v1/namespaces/default/schedules/http-schedule";
    let schedule = json!({
        "schedule": {
            "spec": { "interval": [{ "interval": "60s" }] },
            "action": {
                "startWorkflow": {
                    "workflowId": "http-scheduled",
                    "workflowType": { "name": "workflow" },
                    "taskQueue": { "name": "queue" }
                }
            }
        },
        "identity": "operator",
        "requestId": "http-create-schedule"
    });
    let deployment_path = "/api/v1/namespaces/default/worker-deployments/http-deployment";
    let deployment = json!({
        "identity": "operator",
        "requestId": "http-create-deployment"
    });
    let routes = [
        (schedule_path, &schedule, "CreateSchedule"),
        (deployment_path, &deployment, "CreateWorkerDeployment"),
    ];

    policy.deny.store(true, Ordering::SeqCst);
    for (path, body, method) in routes {
        let (status, reply) = post(addr, path, body).await?;
        assert_eq!(status, 403, "{method}: {reply}");
        assert_eq!(reply["message"], "Request unauthorized.", "{method}");
        assert_eq!(
            policy.take(),
            vec![(api_name(method), Some("default".to_owned()))],
            "{method}"
        );
    }

    // Nothing was created: read back over gRPC as an allowed caller.
    policy.deny.store(false, Ordering::SeqCst);
    let missing_schedule = grpc
        .describe_schedule(DescribeScheduleRequest {
            namespace: "default".to_owned(),
            schedule_id: "http-schedule".to_owned(),
        })
        .await
        .expect_err("a refused create left no schedule");
    assert_eq!(missing_schedule.code(), Code::NotFound);
    let missing_deployment = grpc
        .describe_worker_deployment(DescribeWorkerDeploymentRequest {
            namespace: "default".to_owned(),
            deployment_name: "http-deployment".to_owned(),
        })
        .await
        .expect_err("a refused create left no deployment");
    assert_eq!(missing_deployment.code(), Code::NotFound);
    policy.take();

    for (path, body, method) in routes {
        let (status, reply) = post(addr, path, body).await?;
        assert_eq!(status, 200, "{method}: {reply}");
        assert_eq!(
            policy.take(),
            vec![(api_name(method), Some("default".to_owned()))],
            "{method}"
        );
    }
    grpc.describe_schedule(DescribeScheduleRequest {
        namespace: "default".to_owned(),
        schedule_id: "http-schedule".to_owned(),
    })
    .await?;
    grpc.describe_worker_deployment(DescribeWorkerDeploymentRequest {
        namespace: "default".to_owned(),
        deployment_name: "http-deployment".to_owned(),
    })
    .await?;

    drop(grpc);
    tokeirad.shutdown().await
}
