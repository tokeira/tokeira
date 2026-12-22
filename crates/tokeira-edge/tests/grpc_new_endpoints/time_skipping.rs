//! Exercise the gRPC decoder before admission with fields the current bindings cannot emit.

use super::*;
use prost::encoding::bytes::encode;
use tonic::{
    Status,
    transport::{Endpoint, Server, server::TcpIncoming},
};

const CONFIGS: [&[u8]; 2] = [
    &[0x10, 1, 0x22, 2, 0x08, 60], // API v1.62.8, disable_propagation and max_skipped_duration
    &[0x12, 4, 8, 60, 16, 1, 0x18, 1], // API v1.63.0, fast_forward and disable_child_propagation
];

fn with_config(request: impl prost::Message, path: &[u32], config: &[u8]) -> Vec<u8> {
    let (outer, nested) = path.split_first().unwrap();
    let mut bytes = config.to_vec();
    for &tag in nested.iter().rev() {
        let mut parent = Vec::new();
        encode(tag, &bytes, &mut parent);
        bytes = parent;
    }
    let mut request = request.encode_to_vec();
    encode(*outer, &bytes, &mut request);
    request
}

fn frame(method: &str, bytes: Vec<u8>) -> http::Request<tonic::body::Body> {
    let mut body = vec![0];
    body.extend_from_slice(&u32::try_from(bytes.len()).unwrap().to_be_bytes());
    body.extend(bytes);
    http::Request::post(format!(
        "/temporal.api.workflowservice.v1.WorkflowService/{method}"
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .body(tonic::body::Body::new(Full::new(Bytes::from(body))))
    .unwrap()
}

async fn call(method: &str, bytes: Vec<u8>) -> Status {
    let response = grpc_with_registered_attributes()
        .await
        .into_service()
        .oneshot(frame(method, bytes))
        .await
        .unwrap();
    Status::from_header_map(response.headers()).unwrap()
}

fn assert_refusal(status: Status) {
    assert_eq!(
        (status.code(), status.message()),
        (Code::Unimplemented, TIME_SKIPPING)
    );
}

fn start_bytes(config: &[u8]) -> Vec<u8> {
    with_config(start_request(WORKFLOW), &[29], config)
}

#[tokio::test]
async fn legacy_start() {
    for config in CONFIGS {
        assert_refusal(call("StartWorkflowExecution", start_bytes(config)).await);
        let status = call(
            "StartWorkflowExecution",
            with_config(start_request(""), &[29], config),
        )
        .await;
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), "WorkflowId is not set on request.");
    }
}

#[tokio::test]
async fn legacy_signal_with_start() {
    for config in CONFIGS {
        let request = workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: WORKFLOW.into(),
            workflow_type: start_request(WORKFLOW).workflow_type,
            task_queue: queue(),
            signal_name: "signal".into(),
            ..Default::default()
        };
        assert_refusal(
            call(
                "SignalWithStartWorkflowExecution",
                with_config(request, &[27], config),
            )
            .await,
        );
    }
}

#[tokio::test]
async fn legacy_update_with_start() {
    for config in CONFIGS {
        let mut bytes = workflowservice::ExecuteMultiOperationRequest {
            namespace: "default".into(),
            ..Default::default()
        }
        .encode_to_vec();
        let mut operation = Vec::new();
        encode(1, &start_bytes(config), &mut operation);
        encode(2, &operation, &mut bytes);
        let update = MultiOperationItem {
            operation: Some(MultiOperationLeg::UpdateWorkflow(update_request(
                WORKFLOW,
                enums::UpdateWorkflowExecutionLifecycleStage::Completed,
            ))),
        };
        encode(2, &update.encode_to_vec(), &mut bytes);
        let status = call("ExecuteMultiOperation", bytes).await;
        assert_eq!(status.code(), Code::Unimplemented);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");
        let legs = multi_operation_statuses(&status);
        assert_eq!(legs.len(), 2);
        assert_eq!(
            (legs[0].0, legs[0].1.as_str()),
            (Code::Unimplemented as i32, TIME_SKIPPING)
        );
        assert_eq!(
            (legs[1].0, legs[1].1.as_str()),
            (Code::Aborted as i32, "Operation was aborted.")
        );
    }
}

fn execution() -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: WORKFLOW.into(),
        run_id: String::new(),
    })
}

#[tokio::test]
async fn legacy_options_update() {
    for config in CONFIGS {
        let request = workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "default".into(),
            workflow_execution: execution(),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["priority".into()],
            }),
            ..Default::default()
        };
        assert_refusal(
            call(
                "UpdateWorkflowExecutionOptions",
                with_config(request, &[3, 3], config),
            )
            .await,
        );
    }
}

#[tokio::test]
async fn legacy_reset_options() {
    for config in CONFIGS {
        let request = workflowservice::ResetWorkflowExecutionRequest {
            namespace: "default".into(),
            request_id: "reset".into(),
            workflow_execution: execution(),
            ..Default::default()
        };
        assert_refusal(
            call(
                "ResetWorkflowExecution",
                with_config(request, &[8, 2, 1, 3], config),
            )
            .await,
        );
    }
}

#[tokio::test]
async fn legacy_options_batch() {
    for config in CONFIGS {
        for reset in [false, true] {
            let mut batch = options_batch("default", reset, false);
            let (tag, op) = match batch.operation.take().unwrap() {
                BatchOperation::UpdateWorkflowOptionsOperation(op) => {
                    (15, with_config(op, &[2, 3], config))
                }
                BatchOperation::ResetOperation(mut op) => {
                    op.post_reset_operations.clear();
                    (14, with_config(op, &[5, 2, 1, 3], config))
                }
                _ => unreachable!(),
            };
            let mut bytes = batch.encode_to_vec();
            encode(tag, &op, &mut bytes);
            assert_refusal(call("StartBatchOperation", bytes).await);
        }
    }
}

#[tokio::test]
async fn legacy_start_over_grpc() {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint =
        Endpoint::from_shared(format!("http://{}", incoming.local_addr().unwrap())).unwrap();
    let service = grpc_with_registered_attributes().await.into_service();
    let server = tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    let channel = endpoint.connect().await.unwrap();
    for config in CONFIGS {
        let response = channel
            .clone()
            .oneshot(frame("StartWorkflowExecution", start_bytes(config)))
            .await
            .unwrap();
        assert_refusal(Status::from_header_map(response.headers()).unwrap());
    }
    server.abort();
}
