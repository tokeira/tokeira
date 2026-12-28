//! Direct generated-trait dispatch. No router, connector, client or socket is built.
use crate::{
    error::{FailureClass, HarnessError},
    rpc::{RpcRequest, RpcResponse},
    scenario::Metadata,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokeira_edge::grpc::{
    operator_service::OperatorServiceGrpc, workflow_service::WorkflowServiceGrpc,
};
use tokeira_proto::{
    operatorservice::operator_service_server::OperatorService as _,
    workflowservice::workflow_service_server::WorkflowService as _,
};
use tokio::time::Instant;
use tonic::{
    Request, Response, Status,
    metadata::{KeyAndValueRef, MetadataKey, MetadataValue},
};

#[derive(Clone, Debug)]
pub(super) struct Adapter {
    pub workflowservice: Arc<WorkflowServiceGrpc>,
    pub operatorservice: Arc<OperatorServiceGrpc>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reply {
    pub source: ReplySource,
    pub metadata: Metadata,
    pub outcome: Result<Box<RpcResponse>, RpcStatus>,
}

// A local backstop expiry cannot serve as evidence of a returned service status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ReplySource {
    Service,
    FixtureDeadline,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RpcStatus {
    pub code: i32,
    pub message: String,
    pub details: Vec<u8>,
}

fn metadata(map: &tonic::metadata::MetadataMap) -> Metadata {
    Metadata {
        entries: map
            .iter()
            .map(|entry| match entry {
                KeyAndValueRef::Ascii(k, v) => (k.as_str().into(), v.as_bytes().to_vec()),
                KeyAndValueRef::Binary(k, v) => (
                    k.as_str().into(),
                    v.to_bytes().expect("valid binary metadata").to_vec(),
                ),
            })
            .collect(),
    }
}

pub(super) fn request<T>(
    value: T,
    headers: &Metadata,
    deadline: Option<Instant>,
) -> Result<Request<T>, HarnessError> {
    let mut result = Request::new(value);
    for (key, bytes) in &headers.entries {
        if key.ends_with("-bin") {
            let key = MetadataKey::from_bytes(key.as_bytes()).map_err(input)?;
            result
                .metadata_mut()
                .append_bin(key, MetadataValue::from_bytes(bytes));
        } else {
            let key = MetadataKey::from_bytes(key.as_bytes()).map_err(input)?;
            let value = MetadataValue::try_from(bytes.as_slice()).map_err(input)?;
            result.metadata_mut().append(key, value);
        }
    }
    if !result.metadata().contains_key("grpc-timeout")
        && let Some(deadline) = deadline
    {
        result.set_timeout(deadline.saturating_duration_since(Instant::now()));
    }
    Ok(result)
}
fn input(error: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(FailureClass::Input, error.to_string())
}
impl Reply {
    pub(super) fn status(status: Status) -> Self {
        Self {
            source: ReplySource::Service,
            metadata: metadata(status.metadata()),
            outcome: Err(RpcStatus {
                code: status.code() as i32,
                message: status.message().into(),
                details: status.details().to_vec(),
            }),
        }
    }
    pub(super) fn deadline_expired() -> Self {
        let mut reply = Self::status(Status::deadline_exceeded("scenario call deadline"));
        reply.source = ReplySource::FixtureDeadline;
        reply
    }
    fn from_response<T>(
        result: Result<Response<T>, Status>,
        wrap: impl FnOnce(T) -> RpcResponse,
    ) -> Self {
        match result {
            Ok(response) => Self {
                source: ReplySource::Service,
                metadata: metadata(response.metadata()),
                outcome: Ok(Box::new(wrap(response.into_inner()))),
            },
            Err(status) => Self::status(status),
        }
    }
}
macro_rules! dispatch {
    ($( $variant:ident, $service:ident, $method:ident, $request:ident, $response:ident; )*) => {
        impl Adapter {
            pub(super) async fn invoke(&self, call: RpcRequest, headers: Metadata, deadline: Option<Instant>) -> Result<Reply, HarnessError> {
                Ok(match call { $(RpcRequest::$variant(value) => Reply::from_response(
                    self.$service.$method(request(value, &headers, deadline)?).await, RpcResponse::$variant),)* })
            }
        }
    };
}
crate::public_methods!(dispatch);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::tests::{on_cluster_stack, run_paused};
    use std::time::Duration;

    #[test]
    fn deadline_metadata_uses_remaining_time_and_respects_explicit_or_missing_headers() {
        run_paused(async || {
            let deadline = Instant::now() + Duration::from_secs(5);
            tokio::time::advance(Duration::from_secs(2)).await;
            let automatic = request((), &Metadata::default(), Some(deadline)).unwrap();
            let mut client = Request::new(());
            client.set_timeout(Duration::from_secs(3));
            assert_eq!(
                automatic.metadata().get("grpc-timeout"),
                client.metadata().get("grpc-timeout")
            );
            for value in [b"500m".as_slice(), b"120S", b"malformed"] {
                let explicit = Metadata {
                    entries: vec![("grpc-timeout".into(), value.to_vec())],
                };
                assert_eq!(
                    request((), &explicit, Some(deadline))
                        .unwrap()
                        .metadata()
                        .get("grpc-timeout")
                        .unwrap()
                        .as_bytes(),
                    value
                );
            }
            assert!(
                request((), &Metadata::default(), None)
                    .unwrap()
                    .metadata()
                    .get("grpc-timeout")
                    .is_none()
            );
        });
    }

    #[test]
    fn status_and_metadata_keep_details_and_duplicate_binary_values() {
        on_cluster_stack(|| {
            let source = Metadata {
                entries: vec![
                    ("x-caller".into(), b"worker".to_vec()),
                    ("x-proof-bin".into(), vec![0, 255]),
                    ("x-proof-bin".into(), vec![1, 254]),
                ],
            };
            let request = request((), &source, None).unwrap();
            let captured = metadata(request.metadata());
            let roundtrip = request_to_metadata(&captured);
            assert_eq!(captured, roundtrip);
            let status = Status::with_details_and_metadata(
                tonic::Code::AlreadyExists,
                "duplicate",
                vec![0, 127, 255].into(),
                request.metadata().clone(),
            );
            let reply = Reply::status(status);
            assert_eq!(reply.metadata, captured);
            assert_eq!(
                reply.outcome.unwrap_err(),
                RpcStatus {
                    code: 6,
                    message: "duplicate".into(),
                    details: vec![0, 127, 255]
                }
            );
        });
    }
    fn request_to_metadata(value: &Metadata) -> Metadata {
        metadata(request((), value, None).unwrap().metadata())
    }
}
