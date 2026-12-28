//! Direct queries use the same authenticated route and
//! connection limits as Nexus. Each method has its own handler capacity.

use prost::Message;
use tokeira_proto::{
    conversions::common::{
        payload_from_domain, payload_to_domain, payloads_from_domain, payloads_to_domain,
    },
    internal::runtime::{
        DispatchQueryTaskRequest, DispatchQueryTaskResponse, QueryTaskFailure,
        dispatch_query_task_response::Result as Reply,
        query_task_dispatch_client::QueryTaskDispatchClient,
        query_task_dispatch_server::{QueryTaskDispatch, QueryTaskDispatchServer},
    },
};
use tokeira_runtime::{QueryCallEnd, QueryResult, RelayedQuery};
use tokeira_types::{RunKey, ShardEpoch};

use super::*;

// A matching error, registry refusal and broken connection can all use
// UNAVAILABLE. Only a matching error ends even a sticky query. Strip
// the private marker before forwarding the status to the caller.
const HOME_REFUSAL: &str = "x-tokeira-query-refusal";
const MATCHING_ERROR: &str = "matching";
const MISSING_RUN: &str = "missing-run";

fn home_error(mut status: Status, reason: &'static str) -> Status {
    status.metadata_mut().insert(
        HOME_REFUSAL,
        tonic::metadata::MetadataValue::from_static(reason),
    );
    status
}

// The outer deadline can drop a call before its own timeout wakes.
struct QueryCall(&'static str);

impl Drop for QueryCall {
    fn drop(&mut self) {
        tokeira_runtime::metrics::record_query_dispatch_call(self.0);
    }
}

impl PeerNexusTasks {
    pub(super) async fn send_query(
        &self,
        home: NexusTaskHome,
        query: &RelayedQuery,
        remaining: Duration,
    ) -> QueryCallEnd {
        let mut call = QueryCall("cancelled");
        let end = match self.call_query(home, query, remaining).await {
            Ok(end) => end,
            Err(mut error) => {
                let refused = error
                    .downcast_mut::<Status>()
                    .and_then(|s| s.metadata_mut().remove(HOME_REFUSAL));
                // Only the two capacity refusals can improve as other
                // callers leave. A message size limit survives every retry.
                let status = error.downcast_ref::<Status>();
                let retry = refused.is_none()
                    && match status.map(Status::code) {
                        Some(Code::ResourceExhausted) => status.is_some_and(|s| {
                            matches!(
                                s.message(),
                                "offer handler limit exceeded"
                                    | "namespace concurrent poller limit exceeded"
                            )
                        }),
                        Some(
                            Code::Unimplemented
                            | Code::Unavailable
                            | Code::DeadlineExceeded
                            | Code::Cancelled,
                        ) => true,
                        _ => {
                            status.is_some_and(|s| s.source().is_some())
                                || error.is::<tokio::time::error::Elapsed>()
                        }
                    };
                if refused.as_ref().is_some_and(|kind| kind == MISSING_RUN) {
                    tracing::debug!(bundle = home.bundle.0, %error, "query run is missing");
                    QueryCallEnd::MissingRun
                } else if refused.is_some_and(|kind| kind == MATCHING_ERROR) {
                    // This is the answer to a query the home admitted.
                    // It can reach a sticky caller without a normal retry.
                    tracing::debug!(bundle = home.bundle.0, %error, "query matching failed");
                    QueryCallEnd::MatchingFailed(error)
                } else if retry {
                    tracing::debug!(bundle = home.bundle.0, %error, "query queue home unavailable");
                    QueryCallEnd::Retry
                } else {
                    tracing::warn!(bundle = home.bundle.0, %error, "query queue home refused the call");
                    QueryCallEnd::Failed(error)
                }
            }
        };
        call.0 = match &end {
            QueryCallEnd::Answered(_) => "answered",
            QueryCallEnd::Retry => "retry",
            QueryCallEnd::Drained(_) => "drained",
            QueryCallEnd::StickyUnavailable => "sticky_unavailable",
            QueryCallEnd::Failed(_)
            | QueryCallEnd::MatchingFailed(_)
            | QueryCallEnd::MissingRun => "failed",
        };
        end
    }

    async fn call_query(
        &self,
        home: NexusTaskHome,
        query: &RelayedQuery,
        remaining: Duration,
    ) -> Result<QueryCallEnd> {
        let remaining = remaining.min(LONGEST_WAIT);
        let mut request = Request::new(DispatchQueryTaskRequest {
            protocol_version: PROTOCOL_VERSION,
            namespace_id: query.namespace_id.0.as_bytes().to_vec(),
            task_queue: query.task_queue.0.clone(),
            bundle_id: home.bundle.0,
            epoch: home.epoch.0,
            remaining: Some(remaining.try_into()?),
            run_key: query.run_key.0.as_bytes().to_vec(),
            barrier: query.barrier,
            sticky: query.sticky,
            query_type: query.query_type.clone(),
            query_args: Some(payloads_from_domain(&query.query_args)),
        });
        request.set_timeout(remaining);
        let departure = Departure::default();
        request.extensions_mut().insert(departure.clone());
        let channel = self
            .channel(home, request.metadata_mut())
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let line = channel.line();
        let mut client = QueryTaskDispatchClient::new(OfferResponseLimit::new(channel))
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        let call = line.run(&departure, client.dispatch_query_task(request));
        let response = tokio::select! {
            biased;
            () = self.passed_over(home, &departure) => return Ok(QueryCallEnd::Retry),
            result = timeout(remaining, call) => result??.into_inner(),
        };
        Ok(match response.result.context("empty query reply")? {
            Reply::Answer(payloads) => QueryCallEnd::Answered(QueryResult::Completed {
                result: payloads_to_domain(&payloads),
            }),
            Reply::Failed(error) => QueryCallEnd::Answered(QueryResult::Failed {
                message: error.message,
                failure: error.failure.as_ref().map(payload_to_domain),
            }),
            Reply::DrainedBuild(build) => QueryCallEnd::Drained(build),
            Reply::StickyUnavailable(_) => QueryCallEnd::StickyUnavailable,
            Reply::Retry(_) => QueryCallEnd::Retry,
        })
    }
}

/// Accepts calls from the owner of the execution. A home cannot forward them.
pub struct QueryDispatchGrpc<R: RunRepository + 'static> {
    runtime: Arc<TokeiraRuntime<R>>,
    long_polls: LongPollGate,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl<R: RunRepository + 'static> fmt::Debug for QueryDispatchGrpc<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryDispatchGrpc").finish_non_exhaustive()
    }
}

impl<R: RunRepository + 'static> QueryDispatchGrpc<R> {
    /// The public workflow poll owns the token and its cleanup guard from
    /// the moment a worker claims the query. Dispatch needs no second guard.
    pub fn new(
        runtime: Arc<TokeiraRuntime<R>>,
        long_polls: LongPollGate,
        peer: Option<Arc<PeerOfferEndpoint>>,
    ) -> Self {
        Self {
            runtime,
            long_polls,
            peer,
        }
    }

    /// Authenticate before decoding payloads. The internal limit applies in both directions.
    pub fn into_service(self) -> OfferGate<QueryTaskDispatchServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(
            QueryTaskDispatchServer::new(self)
                .max_decoding_message_size(MAX_MESSAGE)
                .max_encoding_message_size(MAX_MESSAGE),
            peer,
        )
    }
}

#[tonic::async_trait]
impl<R: RunRepository + 'static> QueryTaskDispatch for QueryDispatchGrpc<R> {
    async fn dispatch_query_task(
        &self,
        request: Request<DispatchQueryTaskRequest>,
    ) -> Result<Response<DispatchQueryTaskResponse>, Status> {
        let call = request.into_inner();
        if call.protocol_version != PROTOCOL_VERSION {
            return Err(Status::unimplemented("unknown version of the call"));
        }
        let bytes = call.encoded_len();
        let malformed = || Status::invalid_argument("malformed query task");
        let remaining =
            Duration::try_from(call.remaining.ok_or_else(malformed)?).map_err(|_| malformed())?;
        if remaining.is_zero() || call.task_queue.is_empty() || call.barrier < 1 {
            return Err(malformed());
        }
        let query = RelayedQuery {
            namespace_id: NamespaceId(
                Uuid::from_slice(&call.namespace_id).map_err(|_| malformed())?,
            ),
            run_key: RunKey(Uuid::from_slice(&call.run_key).map_err(|_| malformed())?),
            task_queue: TaskQueueName(call.task_queue),
            sticky: call.sticky,
            barrier: call.barrier,
            query_type: call.query_type,
            query_args: payloads_to_domain(call.query_args.as_ref().ok_or_else(malformed)?),
        };
        self.long_polls.admit_wait()?;
        let result = tokio::select! {
            biased;
            () = self.long_polls.stopped() => return Err(stopping()),
            end = self.runtime.relay_query(query, ShardId(call.bundle_id), ShardEpoch(call.epoch), remaining.min(LONGEST_WAIT), bytes) => end,
        };
        let reply = match result {
            // Long-running queries count as concurrent calls
            // (common/rpc/interceptor/concurrent_request_limit.go:38-42 @ v1.32.0).
            None => {
                return Err(Status::resource_exhausted(
                    "namespace concurrent poller limit exceeded",
                ));
            }
            // A relay names the execution only by its storage key. Once
            // deleted, the owner supplies both public IDs from admission.
            Some(QueryCallEnd::MissingRun) => {
                return Err(home_error(
                    Status::not_found("workflow execution not found"),
                    MISSING_RUN,
                ));
            }
            Some(QueryCallEnd::MatchingFailed(error)) => {
                return Err(home_error(
                    crate::EdgeError::from(error).into(),
                    MATCHING_ERROR,
                ));
            }
            Some(QueryCallEnd::Failed(error)) => {
                return Err(home_error(crate::EdgeError::from(error).into(), "1"));
            }
            Some(QueryCallEnd::Retry) => Reply::Retry(true),
            Some(QueryCallEnd::StickyUnavailable) => Reply::StickyUnavailable(true),
            Some(QueryCallEnd::Drained(build)) => Reply::DrainedBuild(build),
            Some(QueryCallEnd::Answered(QueryResult::Completed { result })) => {
                Reply::Answer(payloads_from_domain(&result))
            }
            Some(QueryCallEnd::Answered(QueryResult::Failed { message, failure })) => {
                Reply::Failed(QueryTaskFailure {
                    message,
                    failure: failure.as_ref().map(payload_from_domain),
                })
            }
            Some(QueryCallEnd::Answered(_)) => {
                return Err(Status::internal("unexpected direct query outcome"));
            }
        };
        Ok(Response::new(DispatchQueryTaskResponse {
            result: Some(reply),
        }))
    }
}
