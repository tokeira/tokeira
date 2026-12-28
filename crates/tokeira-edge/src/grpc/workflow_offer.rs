//! Offer-only wire admission and transport limits.
//!
//! The gate runs before decoding and shares its semaphore across connections.
//! Public start forwarding retains its own authorization and response budget.
//! Valid offers enter acquisition-scoped runtime admission without starting work.

pub mod delivery;

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use http::{HeaderMap, Request, Response};
use http_body_util::Limited;
use prost::Message as _;
use tokeira_auth::peer::{MAX_AUTHORIZATION_BYTES, PeerError, PeerSigner, PeerVerifier};
use tokeira_proto::internal::runtime::{
    OfferOutcome, OfferQueue, OfferQueueKind, OfferRoutingMode, OfferStickyUnavailableReason,
    OfferVersionBehavior, OfferWorkflowTaskRequest, OfferWorkflowTaskResponse,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Status, body::Body, server::NamedService};
use tower::Service;
use uuid::Uuid;

use super::peer_transport::PeerChannel;

/// Fixed pre-decode request budget, equal to the unchanged start request budget.
pub const MAX_OFFER_REQUEST_BYTES: usize = 64 * 1024;
/// Offer replies contain only bounded typed outcomes, never start attachments.
pub const MAX_OFFER_RESPONSE_BYTES: usize = 4 * 1024;
/// Node-wide cap; overload never queues a waiter.
pub const MAX_OFFER_HANDLERS: usize = 64;
/// Includes credentials, decode and handling; no caller can enlarge this budget.
pub const OFFER_TIMEOUT: Duration = Duration::from_millis(500);
/// Exact internal route, absent from no-peer deployments.
pub const OFFER_PATH: &str = "/tokeira.internal.runtime.v1.WorkflowTaskDispatch/OfferWorkflowTask";
/// Reference-only delivery has a separate credential purpose and handler budget.
pub const OUTBOUND_PATH: &str = "/tokeira.internal.runtime.v1.OutboundDelivery/Deliver";
/// Default peer budget including authoritative reads. System Nexus supplies
/// its own gRPC deadline, bounded by the history request timeout.
pub const OUTBOUND_TIMEOUT: Duration = Duration::from_secs(5);

/// Batch targets applied at one time. Unlike the other purposes, a call over this
/// number waits.
const BATCH_HANDLERS: usize = 64;

/// Starts, cancels and terminates of schedules on other nodes that are made at one time. A
/// call over this number waits too, so many schedules that fire together can't fill the
/// node that owns the workflows.
const SCHEDULE_HANDLERS: usize = 64;

/// What a peer asks for with an ordinary authorization header. Each purpose has
/// its own handler slots even where two methods share a credential.
#[derive(Clone, Copy, Debug)]
enum PeerPurpose {
    Offer,
    Outbound,
    NexusCompletion,
    NexusDispatch,
    QueryDispatch,
    Batch,
    Schedule,
}

fn dispatch_purpose(path: &str) -> Option<PeerPurpose> {
    match path {
        super::nexus_dispatch::PATH => Some(PeerPurpose::NexusDispatch),
        super::nexus_dispatch::QUERY_PATH => Some(PeerPurpose::QueryDispatch),
        _ => None,
    }
}

/// Validated bootstrap capability. Construction is restricted to peer startup.
pub struct PeerOfferEndpoint {
    verifier: PeerVerifier,
    clock: Arc<dyn tokeira_clock::Clock>,
    // Only a validated endpoint can supply the sender's purpose-specific signer.
    signer: PeerSigner,
    handlers: Arc<Semaphore>,
    outbound_handlers: Arc<Semaphore>,
    activity_start_handlers: Arc<Semaphore>,
    nexus_completion_handlers: Arc<Semaphore>,
    nexus_dispatch_handlers: Arc<Semaphore>,
    query_dispatch_handlers: Arc<Semaphore>,
    batch_handlers: Arc<Semaphore>,
    schedule_handlers: Arc<Semaphore>,
}

impl fmt::Debug for PeerOfferEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerOfferEndpoint").finish_non_exhaustive()
    }
}

impl PeerOfferEndpoint {
    /// Both adapters must have been validated against the same protected-file profile.
    pub fn new(verifier: PeerVerifier, signer: PeerSigner) -> Self {
        Self {
            verifier,
            clock: tokeira_clock::system_clock(),
            signer,
            handlers: Arc::new(Semaphore::new(MAX_OFFER_HANDLERS)),
            outbound_handlers: Arc::new(Semaphore::new(32)),
            activity_start_handlers: Arc::new(Semaphore::new(32)),
            nexus_completion_handlers: Arc::new(Semaphore::new(
                super::nexus_completion::COMPLETIONS_AT_ONCE,
            )),
            nexus_dispatch_handlers: Arc::new(Semaphore::new(
                super::nexus_dispatch::DISPATCHES_AT_ONCE,
            )),
            query_dispatch_handlers: Arc::new(Semaphore::new(
                super::nexus_dispatch::DISPATCHES_AT_ONCE,
            )),
            batch_handlers: Arc::new(Semaphore::new(BATCH_HANDLERS)),
            schedule_handlers: Arc::new(Semaphore::new(SCHEDULE_HANDLERS)),
        }
    }

    /// Share the runtime's wall clock so dispatch deadlines and token validity
    /// advance together, including when the node runs on simulated time.
    pub fn with_clock(mut self, clock: Arc<dyn tokeira_clock::Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Unix seconds for every peer signing and verification purpose.
    /// A clock before the Unix epoch fails closed instead of wrapping.
    pub fn unix_seconds(&self) -> Result<u64, std::num::TryFromIntError> {
        self.clock.now().unix_timestamp().try_into()
    }

    /// Validated local signer; each internal purpose uses its distinct audience.
    pub fn signer(&self) -> &PeerSigner {
        &self.signer
    }

    fn enter(&self, headers: &HeaderMap, now: u64) -> Result<OwnedSemaphorePermit, Status> {
        self.enter_purpose(headers, now, PeerPurpose::Offer)
    }

    fn enter_purpose(
        &self,
        headers: &HeaderMap,
        now: u64,
        purpose: PeerPurpose,
    ) -> Result<OwnedSemaphorePermit, Status> {
        let permit = self
            .handlers_for(purpose)
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("offer handler limit exceeded"))?;
        self.authenticate(headers, now, purpose)?;
        Ok(permit)
    }

    fn authenticate(
        &self,
        headers: &HeaderMap,
        now: u64,
        purpose: PeerPurpose,
    ) -> Result<(), Status> {
        // Count every header value, not only the first authorization value. This
        // bounds attacker-supplied metadata before JWT parsing/allocation.
        let bytes = headers.iter().try_fold(0usize, |total, (name, value)| {
            total
                .checked_add(name.as_str().len())?
                .checked_add(value.len())
        });
        if bytes.is_none_or(|bytes| bytes > MAX_AUTHORIZATION_BYTES) {
            return Err(Status::resource_exhausted("offer metadata limit exceeded"));
        }
        let mut values = headers.get_all(http::header::AUTHORIZATION).iter();
        let value = values
            .next()
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("peer authentication required"))?;
        if values.next().is_some() {
            return Err(Status::unauthenticated("ambiguous peer authentication"));
        }
        match purpose {
            PeerPurpose::Offer => self.verifier.verify_at(value, now),
            PeerPurpose::Outbound => self.verifier.verify_outbound_at(value, now),
            PeerPurpose::NexusCompletion => self.verifier.verify_nexus_completion_at(value, now),
            PeerPurpose::NexusDispatch | PeerPurpose::QueryDispatch => {
                self.verifier.verify_nexus_dispatch_at(value, now)
            }
            PeerPurpose::Batch => self.verifier.verify_batch_at(value, now),
            PeerPurpose::Schedule => self.verifier.verify_schedule_at(value, now),
        }
        .map_err(peer_status)
    }

    fn enter_activity_start(
        &self,
        headers: &HeaderMap,
        now: u64,
    ) -> Result<OwnedSemaphorePermit, Status> {
        let permit = self
            .activity_start_handlers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("activity start handler limit exceeded"))?;
        let bytes = headers.iter().try_fold(0usize, |total, (name, value)| {
            total
                .checked_add(name.as_str().len())?
                .checked_add(value.len())
        });
        if bytes.is_none_or(|bytes| bytes > 8 * 1024) {
            return Err(Status::resource_exhausted(
                "activity start metadata exceeds 8 KiB",
            ));
        }
        let mut values = headers.get_all("x-tokeira-peer-authorization").iter();
        let value = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                Status::unauthenticated("activity start peer authentication required")
            })?;
        if values.next().is_some() {
            return Err(Status::unauthenticated(
                "ambiguous activity start peer authentication",
            ));
        }
        self.verifier
            .verify_activity_start_at(value, now)
            .map_err(peer_status)?;
        Ok(permit)
    }

    #[cfg(test)]
    pub(super) fn dispatch_handlers(&self, path: &str) -> &Semaphore {
        self.handlers_for(dispatch_purpose(path).unwrap())
    }

    fn handlers_for(&self, purpose: PeerPurpose) -> &Arc<Semaphore> {
        match purpose {
            PeerPurpose::Offer => &self.handlers,
            PeerPurpose::Outbound => &self.outbound_handlers,
            PeerPurpose::NexusCompletion => &self.nexus_completion_handlers,
            PeerPurpose::NexusDispatch => &self.nexus_dispatch_handlers,
            PeerPurpose::QueryDispatch => &self.query_dispatch_handlers,
            PeerPurpose::Batch => &self.batch_handlers,
            PeerPurpose::Schedule => &self.schedule_handlers,
        }
    }
}

fn peer_status(error: PeerError) -> Status {
    match error {
        PeerError::TooLarge => Status::resource_exhausted("offer authentication limit exceeded"),
        PeerError::PermissionDenied => {
            Status::permission_denied("identity has no grant for this peer purpose")
        }
        _ => Status::unauthenticated("invalid peer authentication"),
    }
}

/// A longer peer timeout is provisional until the receiver decodes a
/// system reference. The header alone must never extend a gate slot.
#[derive(Clone, Debug, Default)]
pub(super) struct OutboundBudget(Arc<AtomicBool>);

impl OutboundBudget {
    /// Only the decoded phase can authorize the longer history call.
    pub(super) fn admit(extensions: &http::Extensions, phase: tokeira_runtime::DeliveryPhase) {
        if phase.system_call_id().is_some()
            && let Some(budget) = extensions.get::<Self>()
        {
            budget.0.store(true, Ordering::Relaxed);
        }
    }
}

/// A caller's right to be handled.
enum Slot {
    Taken(OwnedSemaphorePermit),
    /// The caller waits for one, within its deadline. It is authenticated already.
    Awaited(Arc<Semaphore>),
}

/// A service wrapper that removes the new route in no-peer modes and bounds
/// active offer decode/verification work across all cloned connections.
#[derive(Clone, Debug)]
pub struct OfferGate<S> {
    inner: S,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl<S> OfferGate<S> {
    pub(crate) fn new(inner: S, peer: Option<Arc<PeerOfferEndpoint>>) -> Self {
        Self { inner, peer }
    }
}

impl<S: NamedService> NamedService for OfferGate<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> Service<Request<B>> for OfferGate<S>
where
    S: Service<Request<B>, Response = Response<Body>> + Send,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        let activity_offer = request.uri().path() == super::activity_dispatch::offer::OFFER_PATH;
        let offer = request.uri().path() == OFFER_PATH;
        let outbound = request.uri().path() == OUTBOUND_PATH;
        let activity_start = request.uri().path() == super::activity_dispatch::START_PATH;
        // Another node's question about a version's queues, or its news of a poller that
        // has stopped or of new routing, has an offer's credentials, deadline and share
        // of the handlers.
        let queues = [
            super::version_pollers::FIND_PATH,
            super::version_stats::READ_PATH,
            super::sticky_release::RELEASE_PATH,
            super::routing_notice::FOLLOW_PATH,
        ]
        .contains(&request.uri().path());
        let completion = request.uri().path() == super::nexus_completion::PATH;
        let dispatch = dispatch_purpose(request.uri().path());
        // A caller of these waits for a slot. A refusal would use up one of its attempts, and
        // it has nothing better to do.
        let patient = match request.uri().path() {
            super::batch_delivery::BATCH_PATH => {
                Some((PeerPurpose::Batch, super::batch_delivery::BATCH_TIMEOUT))
            }
            super::schedule_delivery::SCHEDULE_PATH => {
                let longest = super::schedule_delivery::SCHEDULE_TIMEOUT;
                Some((PeerPurpose::Schedule, longest))
            }
            _ => None,
        };
        if !offer
            && !activity_offer
            && !outbound
            && !activity_start
            && !queues
            && !completion
            && dispatch.is_none()
            && patient.is_none()
        {
            return Box::pin(self.inner.call(request));
        }
        let start = tokio::time::Instant::now();
        let mut extension = None;
        let deadline = start
            + if activity_start {
                Duration::from_secs(10)
            } else if outbound {
                let requested =
                    super::deadline::grpc_timeout(request.headers()).unwrap_or(OUTBOUND_TIMEOUT);
                if requested > OUTBOUND_TIMEOUT {
                    let budget = OutboundBudget::default();
                    request.extensions_mut().insert(budget.clone());
                    // Both ceilings include authentication and decoding. A peer
                    // cannot restart the clock when it reveals the phase
                    // (components/nexusoperations/config.go:15-19 @ v1.32.0).
                    let cap = tokeira_runtime::nexus::NEXUS_REQUEST_TIMEOUT.unsigned_abs();
                    extension = Some((budget, start + requested.min(cap)));
                }
                requested.min(OUTBOUND_TIMEOUT)
            } else if completion {
                super::nexus_completion::ANSWER_TIMEOUT
            } else if dispatch.is_some() {
                // The call lasts as long as the sender waits for a worker's answer.
                super::deadline::grpc_timeout(request.headers())
                    .unwrap_or_default()
                    .min(super::nexus_dispatch::LONGEST_CALL)
            } else if let Some((_, longest)) = patient {
                super::deadline::grpc_timeout(request.headers())
                    .map_or(longest, |requested| requested.min(longest))
            } else {
                OFFER_TIMEOUT
            };
        let entered = match self.peer.as_ref().map(|peer| (peer, peer.unix_seconds())) {
            None => Err(Status::unimplemented("unknown method")),
            Some((peer, Ok(now))) => {
                let headers = request.headers();
                if activity_start {
                    peer.enter_activity_start(headers, now).map(Slot::Taken)
                } else if outbound {
                    peer.enter_purpose(headers, now, PeerPurpose::Outbound)
                        .map(Slot::Taken)
                } else if completion {
                    peer.enter_purpose(headers, now, PeerPurpose::NexusCompletion)
                        .map(Slot::Taken)
                } else if let Some(purpose) = dispatch {
                    peer.enter_purpose(headers, now, purpose).map(Slot::Taken)
                } else if let Some((purpose, _)) = patient {
                    peer.authenticate(headers, now, purpose)
                        .map(|()| Slot::Awaited(peer.handlers_for(purpose).clone()))
                } else {
                    peer.enter(headers, now).map(Slot::Taken)
                }
            }
            _ => Err(Status::unavailable("peer clock unavailable")),
        };
        let slot = match entered {
            Ok(slot) => slot,
            Err(status) => {
                if offer {
                    record_failure(&status);
                } else if activity_offer {
                    super::activity_dispatch::offer::record_failure(&status);
                }
                return Box::pin(async move { Ok(status.into_http()) });
            }
        };
        // The generated server reads and decodes the request when this is first polled,
        // so a caller that waits for a slot costs no more than its headers.
        let response = self.inner.call(request);
        Box::pin(async move {
            let permit = match slot {
                Slot::Taken(permit) => permit,
                Slot::Awaited(handlers) => {
                    match tokio::time::timeout_at(deadline, handlers.acquire_owned()).await {
                        Ok(permit) => permit.expect("the handler slots are never closed"),
                        Err(_) => {
                            let status = Status::deadline_exceeded("no handler slot became free");
                            return Ok(status.into_http());
                        }
                    }
                }
            };
            tokio::pin!(response);
            let mut result = if matches!(patient, Some((PeerPurpose::Batch, _))) {
                // A deadline ends the RPC even if its deletion is committing.
                // Share this place with the deletion so another target cannot
                // take it while the first is still working on the run.
                let target = tokeira_runtime::scope_batch_target(permit, &mut response);
                tokio::time::timeout_at(deadline, target).await
            } else {
                tokio::time::timeout_at(deadline, &mut response).await
            };
            if result.is_err()
                && let Some((budget, extended)) = extension
                && budget.0.load(Ordering::Relaxed)
            {
                result = tokio::time::timeout_at(extended, response).await;
            }
            match result {
                // A Nexus task that is too large stays too large. Its sender mustn't take
                // that for a lack of room and send it every second.
                Ok(Ok(result))
                    if dispatch.is_none()
                        && result
                            .headers()
                            .get("grpc-status")
                            .is_some_and(|value| value == "11") =>
                {
                    // Tonic's pre-decode message cap reports OutOfRange. Offer
                    // overload uses ResourceExhausted; Start keeps its mapping.
                    let status = Status::resource_exhausted("offer request limit exceeded");
                    if offer {
                        record_failure(&status);
                    } else if activity_offer {
                        super::activity_dispatch::offer::record_failure(&status);
                    }
                    Ok(status.into_http())
                }
                Ok(result) => result,
                Err(_) => {
                    let status = Status::deadline_exceeded("offer attempt deadline exceeded");
                    if offer {
                        record_failure(&status);
                    } else if activity_offer {
                        super::activity_dispatch::offer::record_failure(&status);
                    }
                    Ok(status.into_http())
                }
            }
        })
    }
}

/// Build the dormant transport adapter with offer-specific receive/send limits.
/// Startup modes that prohibit peers must never call this constructor.
pub fn offer_client(
    channel: PeerChannel,
) -> tokeira_proto::internal::runtime::workflow_task_dispatch_client::WorkflowTaskDispatchClient<
    OfferResponseLimit<PeerChannel>,
> {
    tokeira_proto::internal::runtime::workflow_task_dispatch_client::WorkflowTaskDispatchClient::new(OfferResponseLimit(channel))
        .max_decoding_message_size(MAX_OFFER_RESPONSE_BYTES)
        .max_encoding_message_size(MAX_OFFER_REQUEST_BYTES)
}

/// Bound peer bodies independently of response headers, with each route's budget.
/// Workflow starts pass through; activity starts retain their full native response budget.
#[derive(Clone, Debug)]
pub struct OfferResponseLimit<S>(S);

impl<S> OfferResponseLimit<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self(inner)
    }
}

impl<S> Service<Request<Body>> for OfferResponseLimit<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let budget = match request.uri().path() {
            OFFER_PATH
            | OUTBOUND_PATH
            | super::activity_dispatch::offer::OFFER_PATH
            | super::version_pollers::FIND_PATH
            | super::sticky_release::RELEASE_PATH
            | super::routing_notice::FOLLOW_PATH
            | super::nexus_completion::PATH
            | super::batch_delivery::BATCH_PATH
            | super::schedule_delivery::SCHEDULE_PATH => Some(MAX_OFFER_RESPONSE_BYTES),
            super::version_stats::READ_PATH => Some(super::version_stats::MAX_RESPONSE_BYTES),
            super::activity_dispatch::START_PATH => Some(super::activity_dispatch::MAX_RESPONSE),
            super::nexus_dispatch::PATH | super::nexus_dispatch::QUERY_PATH => {
                Some(super::nexus_dispatch::MAX_MESSAGE)
            }
            _ => None,
        };
        let response = self.0.call(request);
        Box::pin(async move {
            let response = response.await?;
            let Some(budget) = budget else {
                return Ok(response);
            };
            // Tonic's trailers-only path uses Streaming::new_empty without the
            // configured decode limit. A successful unary peer reply must carry a
            // message and trailers, so reject initial grpc-status=0 before that
            // path can allocate from an untrusted frame's declared length.
            if response
                .headers()
                .get("grpc-status")
                .is_some_and(|value| value == "0")
            {
                return Ok(Status::internal("malformed peer response").into_http());
            }
            // Allow the five-byte gRPC header in addition to one uncompressed
            // message; compression is disabled. Extra frames share this budget.
            Ok(response.map(|body| Body::new(Limited::new(body, budget + 5))))
        })
    }
}

pub(crate) fn record_failure(status: &Status) {
    metrics::counter!(tokeira_runtime::metrics::WORKFLOW_OFFER_DELIVERY_TOTAL, "source" => "pushed", "outcome" => match status.code() {
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied => "authentication",
        tonic::Code::ResourceExhausted => "capacity", tonic::Code::DeadlineExceeded => "deadline",
        tonic::Code::InvalidArgument => "invalid", _ => "transport",
    }).increment(1);
}

fn invalid() -> Status {
    Status::invalid_argument("malformed workflow offer")
}

fn timestamp(value: Option<&prost_types::Timestamp>) -> Result<(i64, i32), Status> {
    let value = value.ok_or_else(invalid)?;
    if !(-62_135_596_800..=253_402_300_799).contains(&value.seconds)
        || !(0..1_000_000_000).contains(&value.nanos)
    {
        return Err(invalid());
    }
    Ok((value.seconds, value.nanos))
}

fn queue(value: Option<&OfferQueue>) -> Result<&OfferQueue, Status> {
    let value = value.ok_or_else(invalid)?;
    if value.name.is_empty() || value.build_id.is_some() && value.deployment.is_none() {
        return Err(invalid());
    }
    Ok(value)
}

/// Implement the spec's field policy without reading or mutating a run.
/// Placement agreement and current incarnation are checked by later admission
/// and authoritative start respectively; neither can be asserted from wire shape.
pub fn validate_request(value: &OfferWorkflowTaskRequest) -> Result<(), Status> {
    if value.encoded_len() > MAX_OFFER_REQUEST_BYTES {
        return Err(Status::resource_exhausted("offer request limit exceeded"));
    }
    for id in [&value.run_key, &value.namespace_id] {
        if Uuid::from_slice(id).map_or(true, |id| id.is_nil()) {
            return Err(invalid());
        }
    }
    if value.logical_seq == 0 || value.logical_seq > i64::MAX as u64 || value.workflow_id.is_empty()
    {
        return Err(invalid());
    }
    let selected = queue(value.selected_queue.as_ref())?;
    let kind = OfferQueueKind::try_from(value.queue_kind).map_err(|_| invalid())?;
    if kind == OfferQueueKind::Unspecified {
        return Err(invalid());
    }
    let routing = value.routing.as_ref().ok_or_else(invalid)?;
    match OfferRoutingMode::try_from(routing.mode).map_err(|_| invalid())? {
        OfferRoutingMode::Live if routing.deployment.is_none() && routing.build_id.is_none() => {}
        OfferRoutingMode::Exact if routing.deployment.is_some() => {}
        _ => return Err(invalid()),
    }
    let directive = value.version_directive.as_ref().ok_or_else(invalid)?;
    let behavior = OfferVersionBehavior::try_from(directive.behavior).map_err(|_| invalid())?;
    if behavior == OfferVersionBehavior::Unspecified
        || directive.build_id.is_some() != directive.deployment.is_some()
        || behavior == OfferVersionBehavior::Pinned
            && (directive.deployment.is_none() || directive.build_id.is_none())
    {
        return Err(invalid());
    }
    let scheduled = timestamp(value.scheduled_at.as_ref())?;
    // No fairness weight is refused. A client can send one that is infinite or not a
    // number, and v1.32.0 passes any between its nodes unchecked. The queue's order gives
    // every weight a valid value (`effective_priority`). A refused task would wait for
    // discovery, which 0.9.1 can't do for a weight that is not a number.
    match &value.sticky_origin {
        None if kind == OfferQueueKind::Sticky => return Err(invalid()),
        None => {}
        Some(origin) => {
            let sticky = queue(origin.sticky_queue.as_ref())?;
            let normal = queue(origin.normal_queue.as_ref())?;
            if origin.worker_identity.is_empty()
                || timestamp(origin.deadline.as_ref())? < scheduled
                || (kind == OfferQueueKind::Sticky && selected != sticky)
                || (kind == OfferQueueKind::Normal && selected.name != normal.name)
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

/// Check typed outcomes and the offer-specific response bound, independent of
/// the dispatch service's larger start-response limit.
pub fn validate_response(value: &OfferWorkflowTaskResponse) -> Result<(), Status> {
    if value.encoded_len() > MAX_OFFER_RESPONSE_BYTES {
        return Err(Status::resource_exhausted("offer response limit exceeded"));
    }
    let outcome = OfferOutcome::try_from(value.outcome).map_err(|_| invalid())?;
    if outcome == OfferOutcome::Unspecified {
        return Err(invalid());
    }
    match (outcome, value.sticky_unavailable_reason) {
        (OfferOutcome::StickyUnavailable, Some(reason)) => {
            if OfferStickyUnavailableReason::try_from(reason).map_err(|_| invalid())?
                == OfferStickyUnavailableReason::Unspecified
            {
                return Err(invalid());
            }
        }
        (OfferOutcome::StickyUnavailable, None) | (_, Some(_)) => return Err(invalid()),
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicI64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use proptest::prelude::*;
    use tokeira_auth::peer::PeerMaterial;
    use tokeira_proto::internal::runtime::{
        FindPolledBuildsRequest, FindPolledBuildsResponse, FollowRoutingRequest,
        FollowRoutingResponse, OfferRouting, OfferVersionDirective, ReadVersionQueuesRequest,
        ReadVersionQueuesResponse, ReleaseStickyQueueRequest, ReleaseStickyQueueResponse,
        StartWorkflowTaskRequest, StartWorkflowTaskResponse,
        workflow_task_dispatch_server::{WorkflowTaskDispatch, WorkflowTaskDispatchServer},
    };
    use tokeira_runtime::{
        DeleteWorkflowRequest, NoopNexusHttpClient, RuntimeShutdownHandle, TokeiraRuntime,
        construction::RuntimeConstruction,
    };
    use tokeira_storage::{
        InMemoryStore,
        test_hooks::{
            StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
            repository::HookedRepository,
        },
    };
    use tokio::sync::Notify;

    struct WireFixture;

    #[derive(Debug, Default)]
    struct HeldRemoval {
        entered: Notify,
        release: Notify,
    }

    #[tonic::async_trait]
    impl StoreHook for HeldRemoval {
        async fn before(&self, call: &StoreCall) -> StoreDecision {
            if call.method == "delete_run_for_bundle" {
                self.entered.notify_one();
                self.release.notified().await;
            }
            StoreDecision::Apply
        }

        fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

        fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
    }

    #[tokio::test(start_paused = true)]
    async fn batch_gate_keeps_the_place_of_a_deletion_past_the_call_deadline() {
        in_task(TaskKey::root("delete"), async {
            let removal = Arc::new(HeldRemoval::default());
            let repo = HookedRepository::new(InMemoryStore::default(), removal.clone());
            let tasks = RuntimeShutdownHandle::manual();
            let runtime = Arc::new(TokeiraRuntime::new_with_construction(
                Arc::new(repo),
                1,
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                Arc::new(NoopNexusHttpClient),
                Default::default(),
                1,
                "owner".into(),
                String::new(),
                true,
                None,
                tokeira_clock::system_clock(),
                RuntimeConstruction::manual(
                    Arc::new(tokeira_types::RandomIdentities),
                    tasks.clone(),
                ),
            ));
            let start = crate::grpc::nexus_completion::tests::start_request();
            let key = start.run_key;
            let deletion = DeleteWorkflowRequest {
                request: tokeira_types::RequestContext::unattributed(start.now),
                now: start.now,
                purge_inline: true,
            };
            runtime.start_workflow(start).await.unwrap();
            let peer = Arc::new(endpoint());
            let token = peer
                .signer()
                .batch_token_at(peer.unix_seconds().unwrap())
                .unwrap();
            let request = Request::builder()
                .uri(crate::grpc::batch_delivery::BATCH_PATH)
                .header("authorization", token.authorization())
                .header("grpc-timeout", "1S")
                .body(Body::empty())
                .unwrap();
            let handler = tower::service_fn(|_| {
                let (runtime, deletion) = (runtime.clone(), deletion.clone());
                async move {
                    runtime.delete_workflow(key, deletion).await?;
                    Ok::<_, anyhow::Error>(Response::new(Body::empty()))
                }
            });
            let mut gate = OfferGate::new(handler, Some(peer.clone()));
            let mut call = gate.call(request);
            tokio::select! {
                () = removal.entered.notified() => {}
                result = &mut call => panic!("call ended before removal: {result:?}"),
            }
            assert_eq!(call.await.unwrap().headers()["grpc-status"], "4");
            assert_eq!(peer.batch_handlers.available_permits(), BATCH_HANDLERS - 1);
            removal.release.notify_one();
            let _all = tokio::time::timeout(
                Duration::from_secs(1),
                peer.batch_handlers.acquire_many(BATCH_HANDLERS as u32),
            )
            .await
            .unwrap()
            .unwrap();
            tasks.begin_shutdown();
            tasks
                .wait(std::time::Instant::now() + Duration::from_secs(2))
                .await
                .unwrap();
        })
        .await;
    }

    #[derive(Debug)]
    struct TokenClock(AtomicI64);

    impl tokeira_clock::Clock for TokenClock {
        fn now(&self) -> time::OffsetDateTime {
            time::OffsetDateTime::from_unix_timestamp(self.0.load(Ordering::SeqCst)).unwrap()
        }
    }

    // Feature: queue-home-delivery, Property 10: renewal and verification share the node clock.
    #[tokio::test]
    async fn peer_clock_expiry_and_renewal_through_gate() {
        let clock = Arc::new(TokenClock(AtomicI64::new(10_000)));
        let peer = Arc::new(endpoint().with_clock(clock.clone()));
        let first = peer
            .signer()
            .token_at(peer.unix_seconds().unwrap())
            .unwrap();
        let server = WorkflowTaskDispatchServer::new(WireFixture);
        let mut gate = OfferGate::new(server, Some(peer.clone()));
        for (now, renew, expected) in [
            (10_000, false, "14"),
            (10_240, true, "14"),
            (10_241, true, "14"),
            (10_329, false, "14"),
            (10_330, false, "16"),
            (10_331, false, "16"),
            (10_331, true, "14"),
        ] {
            clock.0.store(now, Ordering::SeqCst);
            let token = if renew {
                peer.signer()
                    .token_at(peer.unix_seconds().unwrap())
                    .unwrap()
            } else {
                first.clone()
            };
            if renew {
                assert_eq!(
                    token.authorization() == first.authorization(),
                    now == 10_240
                );
            }
            let request = Request::builder()
                .uri(OFFER_PATH)
                .header("content-type", "application/grpc")
                .header("authorization", token.authorization())
                .body(framed(request().encode_to_vec()))
                .unwrap();
            let response = gate.call(request).await.unwrap();
            // Unavailable is the fixture handler's reply, proving the real
            // gate verified the signature and policy before reaching it.
            assert_eq!(response.headers()["grpc-status"], expected);
        }
        clock.0.store(-1, Ordering::SeqCst);
        assert!(peer.unix_seconds().is_err());
    }

    #[tonic::async_trait]
    impl WorkflowTaskDispatch for WireFixture {
        async fn offer_workflow_task(
            &self,
            request: tonic::Request<OfferWorkflowTaskRequest>,
        ) -> Result<tonic::Response<OfferWorkflowTaskResponse>, Status> {
            validate_request(request.get_ref())?;
            Err(Status::unavailable("admission unavailable"))
        }

        async fn find_polled_builds(
            &self,
            _: tonic::Request<FindPolledBuildsRequest>,
        ) -> Result<tonic::Response<FindPolledBuildsResponse>, Status> {
            Ok(tonic::Response::new(FindPolledBuildsResponse::default()))
        }

        async fn read_version_queues(
            &self,
            _: tonic::Request<ReadVersionQueuesRequest>,
        ) -> Result<tonic::Response<ReadVersionQueuesResponse>, Status> {
            Ok(tonic::Response::new(ReadVersionQueuesResponse::default()))
        }

        async fn release_sticky_queue(
            &self,
            _: tonic::Request<ReleaseStickyQueueRequest>,
        ) -> Result<tonic::Response<ReleaseStickyQueueResponse>, Status> {
            Ok(tonic::Response::new(ReleaseStickyQueueResponse {}))
        }

        async fn follow_routing(
            &self,
            _: tonic::Request<FollowRoutingRequest>,
        ) -> Result<tonic::Response<FollowRoutingResponse>, Status> {
            Ok(tonic::Response::new(FollowRoutingResponse {}))
        }

        async fn start_workflow_task(
            &self,
            _: tonic::Request<StartWorkflowTaskRequest>,
        ) -> Result<tonic::Response<StartWorkflowTaskResponse>, Status> {
            Ok(tonic::Response::new(StartWorkflowTaskResponse {
                started_task_json: vec![0; MAX_OFFER_RESPONSE_BYTES + 1],
                decorations_proto: vec![],
            }))
        }
    }

    fn framed(payload: Vec<u8>) -> Body {
        let mut frame = vec![0];
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        Body::new(Full::new(Bytes::from(frame)))
    }

    fn padded_request(size: usize) -> Vec<u8> {
        let mut bytes = request().encode_to_vec();
        // Field 99 is an unknown length-delimited field. Its tag and three-byte
        // length prefix consume five bytes at these request sizes.
        let padding = size - bytes.len() - 5;
        bytes.extend_from_slice(&[0x9a, 0x06]);
        prost::encoding::encode_varint(padding as u64, &mut bytes);
        bytes.resize(size, 0);
        bytes
    }

    struct ReplyFixture(usize, bool);

    struct PendingReply(Option<tokeira_runtime::DeliveryPhase>);

    impl Service<Request<Body>> for PendingReply {
        type Response = Response<Body>;
        type Error = std::convert::Infallible;
        type Future = std::future::Pending<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            if let Some(phase) = self.0 {
                OutboundBudget::admit(request.extensions(), phase);
            }
            std::future::pending()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outbound_gate_honors_the_request_budget_with_a_server_cap() {
        let peer = Arc::new(endpoint());
        let authorization = peer
            .signer()
            .outbound_token_at(peer.unix_seconds().unwrap())
            .unwrap();
        let ordinary = Some(tokeira_runtime::DeliveryPhase::External);
        let system = Some(tokeira_runtime::DeliveryPhase::SystemNexus {
            call_id: Uuid::new_v4(),
        });
        for (phase, timeout, expected) in [
            (None, Some("60S"), 5),
            (ordinary, None, 5),
            (ordinary, Some("3S"), 3),
            (ordinary, Some("60S"), 5),
            (system, None, 5),
            (system, Some("bad"), 5),
            (system, Some("3S"), 3),
            (system, Some("7S"), 7),
            (system, Some("60S"), 10),
        ] {
            let mut builder = Request::builder()
                .uri(OUTBOUND_PATH)
                .header("authorization", authorization.authorization());
            if let Some(timeout) = timeout {
                builder = builder.header("grpc-timeout", timeout);
            }
            let mut gate = OfferGate::new(PendingReply(phase), Some(peer.clone()));
            let start = tokio::time::Instant::now();
            let response = gate
                .call(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.headers()["grpc-status"], "4");
            assert_eq!(start.elapsed(), Duration::from_secs(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn activity_handler_deadline_and_cancellation_release_capacity() {
        let peer = Arc::new(endpoint());
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let authorization = peer.signer().activity_start_token_at(now).unwrap();
        let request = || {
            Request::builder()
                .uri(super::super::activity_dispatch::START_PATH)
                .header(
                    "x-tokeira-peer-authorization",
                    authorization.authorization(),
                )
                .body(Body::empty())
                .unwrap()
        };
        let mut gate = OfferGate::new(PendingReply(None), Some(peer.clone()));
        let mut active = (0..32).map(|_| gate.call(request())).collect::<Vec<_>>();
        assert_eq!(
            gate.call(request()).await.unwrap().headers()["grpc-status"],
            "8"
        );
        let pending = active.pop().unwrap();
        drop(active);
        assert_eq!(peer.activity_start_handlers.available_permits(), 31);
        let began = tokio::time::Instant::now();
        let response = pending.await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "4");
        assert_eq!(began.elapsed(), Duration::from_secs(10));
        assert_eq!(peer.activity_start_handlers.available_permits(), 32);
    }

    impl Service<Request<Body>> for ReplyFixture {
        type Response = Response<Body>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: Request<Body>) -> Self::Future {
            let mut payload = vec![8, OfferOutcome::Admitted as u8, 0x9a, 0x06];
            prost::encoding::encode_varint((self.0 - 6) as u64, &mut payload);
            payload.resize(self.0, 0);
            let mut response = Response::builder().header("content-type", "application/grpc");
            let body = if self.1 {
                response = response.header("grpc-status", "0");
                framed(payload)
            } else {
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", "0".parse().unwrap());
                Body::new(framed(payload).with_trailers(std::future::ready(Some(Ok(trailers)))))
            };
            std::future::ready(Ok(response.body(body).unwrap()))
        }
    }

    #[tokio::test]
    async fn outbound_route_rejects_offer_credentials_and_absent_peer_before_decode() {
        let peer = Arc::new(endpoint());
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let offer = peer.signer().token_at(now).unwrap();
        for (configured, authorization, expected) in [
            (None, None, "12"),
            (Some(peer.clone()), None, "16"),
            (Some(peer.clone()), Some(offer.authorization()), "7"),
        ] {
            let mut gate = OfferGate::new(ReplyFixture(0, false), configured);
            let mut request = Request::builder().uri(OUTBOUND_PATH);
            if let Some(value) = authorization {
                request = request.header("authorization", value);
            }
            let response = gate
                .call(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.headers()["grpc-status"], expected);
        }
    }

    // Feature: queue-home-delivery, Property 7
    // The receive budget includes unknown wire fields, even when the decoded
    // response would fit in a few bytes. This fixture is not an offer handler.
    #[tokio::test]
    async fn exact_and_one_over_response_frames() {
        for (size, initial_status) in [
            (MAX_OFFER_RESPONSE_BYTES, false),
            (MAX_OFFER_RESPONSE_BYTES + 1, false),
            (MAX_OFFER_RESPONSE_BYTES, true),
            (MAX_OFFER_RESPONSE_BYTES + 1, true),
        ] {
            let mut client = tokeira_proto::internal::runtime::workflow_task_dispatch_client::WorkflowTaskDispatchClient::new(OfferResponseLimit(ReplyFixture(size, initial_status)))
                .max_decoding_message_size(MAX_OFFER_RESPONSE_BYTES)
                .max_encoding_message_size(MAX_OFFER_REQUEST_BYTES);
            let result = client.offer_workflow_task(request()).await;
            assert_eq!(
                result.is_ok(),
                size == MAX_OFFER_RESPONSE_BYTES && !initial_status
            );
            if let Ok(response) = result {
                validate_response(response.get_ref()).unwrap();
            }
        }
    }

    // Feature: queue-home-delivery, Property 7
    // The frame cap precedes decoding (including discarded unknown fields), and
    // installing the offer gate cannot shrink the existing start response.
    #[tokio::test]
    async fn predecode_limits_and_start_response_are_independent() {
        let peer = Arc::new(endpoint());
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let authorization = peer.signer().token_at(now).unwrap();
        let server = WorkflowTaskDispatchServer::new(WireFixture)
            .max_decoding_message_size(MAX_OFFER_REQUEST_BYTES)
            .max_encoding_message_size(128 * 1024 * 1024);
        let mut gate = OfferGate::new(server, Some(peer));
        for (size, status) in [
            (MAX_OFFER_REQUEST_BYTES, "14"),
            (MAX_OFFER_REQUEST_BYTES + 1, "8"),
        ] {
            let request = Request::builder()
                .uri(OFFER_PATH)
                .header("content-type", "application/grpc")
                .header("authorization", authorization.authorization())
                .body(framed(padded_request(size)))
                .unwrap();
            let response = gate.call(request).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], status);
        }
        let request = Request::builder()
            .uri("/tokeira.internal.runtime.v1.WorkflowTaskDispatch/StartWorkflowTask")
            .header("content-type", "application/grpc")
            .body(framed(StartWorkflowTaskRequest::default().encode_to_vec()))
            .unwrap();
        let response = gate.call(request).await.unwrap();
        let body = response.into_body().collect().await.unwrap();
        assert_eq!(body.trailers().unwrap()["grpc-status"], "0");
        assert!(body.to_bytes().len() > MAX_OFFER_RESPONSE_BYTES);
        let mut absent = OfferGate::new(WorkflowTaskDispatchServer::new(WireFixture), None);
        let response = absent
            .call(
                Request::builder()
                    .uri(OFFER_PATH)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.headers()["grpc-status"], "12");
    }

    fn request() -> OfferWorkflowTaskRequest {
        OfferWorkflowTaskRequest {
            workflow_id: "workflow".into(),
            run_key: Uuid::new_v4().as_bytes().to_vec(),
            namespace_id: Uuid::new_v4().as_bytes().to_vec(),
            logical_seq: 1,
            selected_queue: Some(OfferQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            queue_kind: OfferQueueKind::Normal as i32,
            routing: Some(OfferRouting {
                mode: OfferRoutingMode::Live as i32,
                ..Default::default()
            }),
            version_directive: Some(OfferVersionDirective {
                behavior: OfferVersionBehavior::Unversioned as i32,
                ..Default::default()
            }),
            scheduled_at: Some(prost_types::Timestamp {
                seconds: 1000,
                nanos: 0,
            }),
            ..Default::default()
        }
    }

    fn endpoint() -> PeerOfferEndpoint {
        let material = PeerMaterial::generate().unwrap();
        PeerOfferEndpoint::new(
            PeerVerifier::new(material.profile().clone()).unwrap(),
            material.signer(material.profile()).unwrap(),
        )
    }

    // A node full of other nodes' Nexus tasks still takes completions and deliveries.
    #[test]
    fn nexus_tasks_have_places_of_their_own() {
        let endpoint = endpoint();
        let signer = endpoint.signer();
        let task = signer.nexus_dispatch_token_at(10_000).unwrap();
        let completion = signer.nexus_completion_token_at(10_000).unwrap();
        let delivery = signer.outbound_token_at(10_000).unwrap();
        let enter = |credential: &tokeira_auth::peer::PeerToken, purpose| {
            let mut headers = HeaderMap::new();
            let credential = credential.authorization().parse().unwrap();
            headers.insert(http::header::AUTHORIZATION, credential);
            endpoint
                .enter_purpose(&headers, 10_000, purpose)
                .map(drop)
                .map_err(|status| status.code())
        };
        let places = super::super::nexus_dispatch::DISPATCHES_AT_ONCE as u32;
        let all = endpoint
            .nexus_dispatch_handlers
            .clone()
            .try_acquire_many_owned(places)
            .unwrap();
        assert_eq!(
            enter(&task, PeerPurpose::NexusDispatch),
            Err(tonic::Code::ResourceExhausted)
        );
        assert_eq!(enter(&completion, PeerPurpose::NexusCompletion), Ok(()));
        assert_eq!(enter(&delivery, PeerPurpose::Outbound), Ok(()));
        drop(all);
        assert_eq!(enter(&task, PeerPurpose::NexusDispatch), Ok(()));
        assert_eq!(enter(&task, PeerPurpose::QueryDispatch), Ok(()));
        assert!(enter(&completion, PeerPurpose::QueryDispatch).is_err());
        assert!(enter(&completion, PeerPurpose::NexusDispatch).is_err());
        assert!(enter(&task, PeerPurpose::NexusCompletion).is_err());
        assert!(enter(&task, PeerPurpose::Outbound).is_err());
    }

    // Feature: queue-home-delivery, Property 7
    // Unknown enums and malformed combinations never reach volatile admission.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: activity-dispatch, Property 9: purpose, total metadata and independent handler capacity precede body decode.
        #[test]
        fn activity_start_has_separate_bounded_admission(release in 1usize..=32) {
            let endpoint = endpoint();
            let mut headers = HeaderMap::new();
            headers.insert("authorization", "Bearer synthetic-worker".parse().unwrap());
            headers.insert("x-tokeira-peer-authorization", endpoint.signer().activity_start_token_at(10_000).unwrap().authorization().parse().unwrap());
            let mut permits = (0..32).map(|_| endpoint.enter_activity_start(&headers, 10_000).unwrap()).collect::<Vec<_>>();
            prop_assert_eq!(endpoint.enter_activity_start(&headers, 10_000).unwrap_err().code(), tonic::Code::ResourceExhausted);
            let mut offer = HeaderMap::new();
            offer.insert("authorization", endpoint.signer().token_at(10_000).unwrap().authorization().parse().unwrap());
            prop_assert!(endpoint.enter(&offer, 10_000).is_ok());
            offer.insert("authorization", endpoint.signer().outbound_token_at(10_000).unwrap().authorization().parse().unwrap());
            prop_assert!(endpoint.enter_purpose(&offer, 10_000, PeerPurpose::Outbound).is_ok());
            permits.truncate(32 - release);
            for _ in 0..release { permits.push(endpoint.enter_activity_start(&headers, 10_000).unwrap()); }
            drop(permits);
            let used: usize = headers.iter().map(|(name, value)| name.as_str().len() + value.len()).sum();
            headers.insert("padding", "x".repeat(8 * 1024 - used - 7).parse().unwrap());
            prop_assert!(endpoint.enter_activity_start(&headers, 10_000).is_ok());
            headers.insert("padding", "x".repeat(8 * 1024 - used - 6).parse().unwrap());
            prop_assert_eq!(endpoint.enter_activity_start(&headers, 10_000).unwrap_err().code(), tonic::Code::ResourceExhausted);
        }

        // Feature: outbound-dispatch-recovery, Property 18: Remote delivery grants no extra authority.
        #[test]
        fn outbound_admission_has_separate_purpose_and_capacity(release in 1usize..=32) {
            let endpoint = endpoint();
            let mut outbound = HeaderMap::new();
            outbound.insert(http::header::AUTHORIZATION, endpoint.signer().outbound_token_at(10_000).unwrap().authorization().parse().unwrap());
            prop_assert!(endpoint.enter(&outbound, 10_000).is_err());
            let mut permits = (0..32).map(|_| endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).unwrap()).collect::<Vec<_>>();
            prop_assert_eq!(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).unwrap_err().code(), tonic::Code::ResourceExhausted);
            let mut offer = HeaderMap::new();
            offer.insert(http::header::AUTHORIZATION, endpoint.signer().token_at(10_000).unwrap().authorization().parse().unwrap());
            prop_assert!(endpoint.enter(&offer, 10_000).is_ok());
            permits.truncate(32 - release);
            for _ in 0..release { permits.push(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).unwrap()); }
            drop(permits);
            let used: usize = outbound.iter().map(|(name, value)| name.as_str().len() + value.len()).sum();
            outbound.insert("padding", "x".repeat(MAX_AUTHORIZATION_BYTES - used - 7).parse().unwrap());
            prop_assert!(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).is_ok());
            outbound.insert("padding", "x".repeat(MAX_AUTHORIZATION_BYTES - used - 6).parse().unwrap());
            prop_assert_eq!(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).unwrap_err().code(), tonic::Code::ResourceExhausted);
        }

        // Completions of other nodes have places of their own, and each one that is
        // done makes room for another.
        #[test]
        fn completions_have_places_of_their_own(release in 1usize..=super::super::nexus_completion::COMPLETIONS_AT_ONCE) {
            let endpoint = endpoint();
            let headers = |credential: Result<tokeira_auth::peer::PeerToken, PeerError>| {
                let mut headers = HeaderMap::new();
                headers.insert(http::header::AUTHORIZATION, credential.unwrap().authorization().parse().unwrap());
                headers
            };
            let completion = headers(endpoint.signer().nexus_completion_token_at(10_000));
            let outbound = headers(endpoint.signer().outbound_token_at(10_000));
            let enter = || endpoint.enter_purpose(&completion, 10_000, PeerPurpose::NexusCompletion);
            prop_assert!(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::NexusCompletion).is_err());
            prop_assert!(endpoint.enter_purpose(&completion, 10_000, PeerPurpose::Outbound).is_err());
            let mut places = (0..super::super::nexus_completion::COMPLETIONS_AT_ONCE).map(|_| enter().unwrap()).collect::<Vec<_>>();
            prop_assert_eq!(enter().unwrap_err().code(), tonic::Code::ResourceExhausted);
            prop_assert!(endpoint.enter_purpose(&outbound, 10_000, PeerPurpose::Outbound).is_ok());
            places.truncate(places.len() - release);
            for _ in 0..release { places.push(enter().unwrap()); }
            prop_assert_eq!(enter().unwrap_err().code(), tonic::Code::ResourceExhausted);
        }

        #[test]
        fn generated_wire_shapes(unknown in 4i32..i32::MAX, mutation in 0u8..9) {
            let mut value = request();
            prop_assert!(validate_request(&value).is_ok());
            match mutation {
                0 => value.queue_kind = unknown,
                1 => value.routing.as_mut().unwrap().mode = unknown,
                2 => value.version_directive.as_mut().unwrap().behavior = unknown,
                3 => value.logical_seq = 0,
                4 => value.run_key.pop().map(|_| ()).unwrap(),
                5 => value.queue_kind = OfferQueueKind::Sticky as i32,
                6 => value.routing.as_mut().unwrap().build_id = Some("present".into()),
                7 => value.scheduled_at.as_mut().unwrap().nanos = 1_000_000_000,
                _ => value.selected_queue.as_mut().unwrap().name.clear(),
            }
            prop_assert_eq!(validate_request(&value).unwrap_err().code(), tonic::Code::InvalidArgument);
            let unknown_outcome = OfferWorkflowTaskResponse { outcome: 7 + unknown % 10000, sticky_unavailable_reason: None };
            let misplaced_reason = OfferWorkflowTaskResponse { outcome: OfferOutcome::Known as i32, sticky_unavailable_reason: Some(1) };
            let unknown_reason = OfferWorkflowTaskResponse { outcome: OfferOutcome::StickyUnavailable as i32, sticky_unavailable_reason: Some(5 + unknown % 10000) };
            prop_assert!(validate_response(&unknown_outcome).is_err());
            prop_assert!(validate_response(&misplaced_reason).is_err());
            prop_assert!(validate_response(&unknown_reason).is_err());
        }

        // Feature: queue-home-delivery, Property 7
        // Exact limits succeed, one-over limits reject without waiting; dropping
        // an attempt immediately returns its handler reservation.
        #[test]
        fn generated_bounds_and_handler_saturation(release in 1usize..=MAX_OFFER_HANDLERS) {
            let endpoint = endpoint();
            let mut headers = HeaderMap::new();
            headers.insert(http::header::AUTHORIZATION, endpoint.signer().token_at(10_000).unwrap().authorization().parse().unwrap());
            let mut permits = (0..MAX_OFFER_HANDLERS).map(|_| endpoint.enter(&headers, 10_000).unwrap()).collect::<Vec<_>>();
            prop_assert_eq!(endpoint.enter(&headers, 10_000).unwrap_err().code(), tonic::Code::ResourceExhausted);
            permits.truncate(MAX_OFFER_HANDLERS - release);
            for _ in 0..release { permits.push(endpoint.enter(&headers, 10_000).unwrap()); }
            drop(permits);
            let used: usize = headers.iter().map(|(name,value)| name.as_str().len() + value.len()).sum();
            headers.insert("padding", "x".repeat(MAX_AUTHORIZATION_BYTES - used - "padding".len()).parse().unwrap());
            prop_assert!(endpoint.enter(&headers, 10_000).is_ok());
            headers.insert("padding", "x".repeat(MAX_AUTHORIZATION_BYTES - used - "padding".len() + 1).parse().unwrap());
            prop_assert_eq!(endpoint.enter(&headers, 10_000).unwrap_err().code(), tonic::Code::ResourceExhausted);
            let mut value = request();
            value.selected_queue.as_mut().unwrap().name = "x".repeat(MAX_OFFER_REQUEST_BYTES - value.encoded_len() - 8);
            while value.encoded_len() < MAX_OFFER_REQUEST_BYTES { value.selected_queue.as_mut().unwrap().name.push('x'); }
            prop_assert_eq!(value.encoded_len(), MAX_OFFER_REQUEST_BYTES);
            prop_assert!(validate_request(&value).is_ok());
            value.selected_queue.as_mut().unwrap().name.push('x');
            prop_assert_eq!(validate_request(&value).unwrap_err().code(), tonic::Code::ResourceExhausted);
        }
    }
}
