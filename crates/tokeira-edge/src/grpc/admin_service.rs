//! Minimal AdminService gRPC surface.
//!
//! tokeira serves only `DescribeMutableState`, which the reset conformance suite
//! (`TestWorkflowResetTestSuite`) uses to read a run's internal `ResetRunId` link
//! and raw status. It also exposes `ExecutionInfo.sticky_task_queue` for the
//! conformance harness's scoped read-only HistoryService projection. Every other
//! `WorkflowMutableState` field defaults (the proto's field numbers match the real
//! persistence proto, so the harness client decodes it correctly). Every other
//! AdminService RPC is `Unimplemented`.

use tonic::{Request, Response, Status, codec::CompressionEncoding};

use tokeira_proto::adminservice::{
    self, DescribeMutableStateResponse, WorkflowExecutionInfo, WorkflowExecutionState,
    WorkflowMutableState,
    admin_service_server::{AdminService as AdminServiceGrpcApi, AdminServiceServer},
};

use crate::{
    Action,
    grpc::{metadata::metadata_to_header_map, translate::execution_status_to_proto},
    interceptors::check_namespace_name_length,
    workflow_service::WorkflowService,
};

#[derive(Clone, Debug)]
pub struct AdminServiceGrpc {
    inner: WorkflowService,
}

impl AdminServiceGrpc {
    pub fn new(inner: WorkflowService) -> Self {
        Self { inner }
    }

    pub fn into_service(self) -> super::status_limit::StatusMessageLimit<AdminServiceServer<Self>> {
        super::status_limit::StatusMessageLimit::new(
            AdminServiceServer::new(self)
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip),
        )
    }
}

#[tonic::async_trait]
impl AdminServiceGrpcApi for AdminServiceGrpc {
    async fn describe_mutable_state(
        &self,
        request: Request<adminservice::DescribeMutableStateRequest>,
    ) -> Result<Response<DescribeMutableStateResponse>, Status> {
        // This request carries a name even though its cluster-level policy
        // receives no namespace (service/frontend/service.go:493-495 and
        // common/rpc/interceptor/namespace_validator.go:111-128 @ v1.32.0).
        check_namespace_name_length(&request.get_ref().namespace)?;
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .admit_request(&headers, None, Action::DescribeMutableState, false)
            .await?;
        let req = request.into_inner();
        // The frontend's `validateExecution`, before any lookup
        // (service/frontend/admin_handler.go:440; validators.go:15-28;
        // errors.go:10-15 @ v1.32.0).
        let execution = req
            .execution
            .ok_or_else(|| Status::invalid_argument("Execution is not set on request."))?;
        if execution.workflow_id.is_empty() {
            return Err(Status::invalid_argument(
                "WorkflowId is not set on request.",
            ));
        }
        let run_id = (!execution.run_id.is_empty())
            .then(|| {
                crate::workflow_service::validated_run_id(
                    &execution.run_id,
                    crate::workflow_service::FRONTEND_INVALID_RUN_ID,
                )
            })
            .transpose()?
            .map(|run_id| run_id.0.to_string());

        let summary = super::deadline::within_deadline(
            &headers,
            self.inner.describe_mutable_state(
                &req.namespace,
                &execution.workflow_id,
                run_id.as_deref(),
            ),
        )
        .await?;

        let mutable_state = WorkflowMutableState {
            execution_info: Some(WorkflowExecutionInfo {
                reset_run_id: summary
                    .reset_run_id
                    .map(|id| id.0.to_string())
                    .unwrap_or_default(),
                original_execution_run_id: summary
                    .original_execution_run_id
                    .map(|id| id.0.to_string())
                    .unwrap_or_default(),
                sticky_task_queue: summary
                    .sticky_task_queue
                    .map(|queue| queue.0)
                    .unwrap_or_default(),
            }),
            execution_state: Some(WorkflowExecutionState {
                status: execution_status_to_proto(summary.status),
            }),
        };

        Ok(Response::new(DescribeMutableStateResponse {
            // Populate both cache and database images — the suite reads whichever
            // `GetDatabaseMutableState()` returns.
            database_mutable_state: Some(mutable_state.clone()),
            cache_mutable_state: Some(mutable_state),
            ..Default::default()
        }))
    }
}
