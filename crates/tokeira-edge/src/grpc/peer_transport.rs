//! Reusable channels and hop-local metadata for workflow owner RPCs.
//!
//! Channels multiplex calls without retaining request credentials. The bounded
//! cache retires idle endpoints when placement changes accumulate over time.
//! How a channel reaches its peer is a [`PeerConnector`]: production dials
//! over TCP, and a harness that carries the cluster's traffic over its own
//! network supplies its own.

use std::{
    collections::BTreeMap,
    error::Error as StdError,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use http::{HeaderMap, Request, Response};
use http_body_util::{BodyExt, Full};
use tonic::{
    Status,
    body::Body,
    transport::{Channel, Endpoint},
};
use tower::{BoxError, Service, ServiceExt};

use super::peer_line::{Departure, Line};

/// Opens a lazy channel to a peer node's configured [`Endpoint`].
///
/// Production uses [`Endpoint::connect_lazy`], a TCP dial. A harness that
/// carries traffic over its own network, such as the turmoil simulator in
/// `tools/simulation/turmoil`, passes one built on
/// [`Endpoint::connect_with_connector_lazy`]. Either way the channel must stay
/// lazy, because the cache creates it while holding its lock.
pub type PeerConnector = Arc<dyn Fn(&Endpoint) -> Channel + Send + Sync>;

/// A unary peer channel that retries once when hyper cancels a request before sending it.
///
/// h2 0.4.16 records even the first, heads-up GOAWAY as a connection error
/// (`recv_go_away`, `src/proto/streams/streams.rs`). Hyper 1.10.1's dispatch task
/// can notice it only when the next request wakes the task (`ClientTask::poll`,
/// `src/proto/h2/client.rs`), then drops the queued request without sending it
/// (`Envelope::drop`, `src/client/dispatch.rs`). A call still open on the retiring
/// connection keeps it open, and this failure possible, until that call ends.
/// Temporal SDK core already retries transport-sourced `Cancelled` statuses
/// (`is_transport_cancelled`, `crates/client/src/retry.rs`).
///
/// Requests must be unary: the body is buffered and its HTTP parts retained for
/// replay. Only a source-chain [`hyper::Error`] with `is_canceled()` permits one
/// retry, after the channel is ready again and can reconnect. Other errors and all
/// responses pass through unchanged; a call that may have reached the peer must
/// never be replayed here. The underlying channel remains lazy and cloneable.
#[derive(Clone, Debug)]
pub struct PeerChannel {
    channel: Channel,
    line: Line,
}

impl PeerChannel {
    fn new(channel: Channel) -> Self {
        Self {
            channel,
            line: Line::default(),
        }
    }

    /// For a caller whose calls shall fail together when the peer can't be reached.
    pub(super) fn line(&self) -> Line {
        self.line.clone()
    }
}

impl Service<Request<Body>> for PeerChannel {
    type Response = Response<Body>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        // Keep the instance whose readiness reserved buffer capacity. A clone
        // shares the connection, but does not inherit that reservation.
        let replacement = self.channel.clone();
        let mut channel = std::mem::replace(&mut self.channel, replacement);
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let bytes = body.collect().await?.to_bytes();
            let departure = parts.extensions.get::<Departure>().cloned();
            let message = || match &departure {
                Some(departure) => departure.clone().message(bytes.clone()),
                None => Body::new(Full::new(bytes.clone())),
            };
            let request = Request::from_parts(parts.clone(), message());
            match channel.call(request).await {
                Err(error) if canceled_before_send(&error) => {
                    let request = Request::from_parts(parts, message());
                    channel
                        .ready()
                        .await?
                        .call(request)
                        .await
                        .map_err(Into::into)
                }
                result => result.map_err(Into::into),
            }
        })
    }
}

fn canceled_before_send(mut error: &(dyn StdError + 'static)) -> bool {
    loop {
        if error
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_canceled)
        {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}

pub(crate) struct PeerChannels {
    // In one order, so that a node that ends in a simulation closes its connections
    // as it did in the run before from the same seed.
    entries: Mutex<BTreeMap<String, (PeerChannel, Instant)>>,
    connect: PeerConnector,
}

impl Default for PeerChannels {
    fn default() -> Self {
        Self::with_connector(Arc::new(Endpoint::connect_lazy))
    }
}

impl fmt::Debug for PeerChannels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerChannels")
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
}

impl PeerChannels {
    pub(crate) fn with_connector(connect: PeerConnector) -> Self {
        Self {
            entries: Mutex::default(),
            connect,
        }
    }

    pub(crate) fn get(&self, authority: &str) -> Result<PeerChannel, Status> {
        let mut entries = self.entries.lock().expect("peer channel cache poisoned");
        if let Some((channel, used)) = entries.get_mut(authority)
            && !channel.line.is_over()
        {
            *used = Instant::now();
            return Ok(channel.clone());
        }
        let endpoint = Endpoint::from_shared(format!("http://{authority}"))
            .map_err(|_| Status::unavailable("workflow-task owner endpoint is invalid"))?
            .connect_timeout(Duration::from_secs(5));
        // A channel whose line has failed isn't used again. It began to connect for the
        // next call at once, and nobody has followed that try since the call was ended.
        let channel = PeerChannel::new((self.connect)(&endpoint));
        if entries.remove(authority).is_none() && entries.len() >= 256 {
            let oldest = entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        entries.insert(authority.to_owned(), (channel.clone(), Instant::now()));
        Ok(channel)
    }
}

// Forwarded starts carry routing coordinates but no poll capabilities.
// This forwarder replaces the caller's header. An older forwarder can pass
// it through, and a worker authorized to call StartWorkflowTask directly
// on the public listener can supply it without going through the offer gate.
// Like poll capabilities, it can only report an opted-out build (up to 255
// bytes) for history. It grants no authority and cannot change routing.
const POLL_BUILD: &str = "tokeira-poll-build-bin";

pub(super) fn poll_stamp(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<Option<tokeira_kernel::WorkerVersionStamp>, tonic::Status> {
    let Some(value) = metadata.get_bin(POLL_BUILD) else {
        return Ok(None);
    };
    let invalid = || tonic::Status::invalid_argument("invalid forwarded poll build");
    let bytes = value.to_bytes().map_err(|_| invalid())?;
    // Forwarding must preserve the public capability check's byte limit.
    if bytes.is_empty() || bytes.len() > super::translate::WORKER_BUILD_ID_SIZE_LIMIT {
        return Err(invalid());
    }
    Ok(Some(tokeira_kernel::WorkerVersionStamp {
        build_id: std::str::from_utf8(&bytes)
            .map_err(|_| invalid())?
            .to_owned(),
        use_versioning: false,
    }))
}

/// Retain the caller's authentication headers across a newly framed peer request.
pub(super) fn peer_metadata(mut headers: HeaderMap) -> tonic::metadata::MetadataMap {
    // Authenticators may consume custom headers. Retain those application
    // headers, but never copy gRPC/HTTP transport negotiation to another hop.
    let remove: Vec<_> = headers
        .keys()
        .filter(|name| {
            name.as_str().starts_with("grpc-")
                || matches!(
                    name.as_str(),
                    "host"
                        | "content-length"
                        | "content-type"
                        | "connection"
                        | "te"
                        | "transfer-encoding"
                        | "trailer"
                        | "upgrade"
                        | "keep-alive"
                )
        })
        .cloned()
        .collect();
    for name in remove {
        headers.remove(name);
    }
    headers.remove(POLL_BUILD);
    tonic::metadata::MetadataMap::from_headers(headers)
}

pub(crate) fn start_metadata(headers: HeaderMap) -> tonic::metadata::MetadataMap {
    let mut metadata = peer_metadata(headers);
    if let Some(stamp) = tokeira_runtime::worker_stamp()
        .filter(|stamp| !stamp.use_versioning && !stamp.build_id.is_empty())
    {
        metadata.insert_bin(
            POLL_BUILD,
            tonic::metadata::MetadataValue::from_bytes(stamp.build_id.as_bytes()),
        );
    }
    metadata
}

#[cfg(test)]
pub(crate) mod test_io {
    //! Adapt in-memory peer connections to the same HTTP/2 client used for TCP.

    use std::{
        io,
        pin::Pin,
        task::{Context, Poll, ready},
    };
    use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
    /// The client and server can run on one runtime without binding a socket.
    pub(crate) struct ClientIo(pub(crate) DuplexStream);

    impl hyper::rt::Read for ClientIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            mut buf: hyper::rt::ReadBufCursor<'_>,
        ) -> Poll<io::Result<()>> {
            let mut bytes = [0; 4096];
            let len = bytes.len().min(buf.remaining());
            let mut read = ReadBuf::new(&mut bytes[..len]);
            ready!(Pin::new(&mut self.0).poll_read(cx, &mut read))?;
            buf.put_slice(read.filled());
            Poll::Ready(Ok(()))
        }
    }

    impl hyper::rt::Write for ClientIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokeira_proto::internal::runtime::{
        OutboundDeliveryRequest, OutboundDeliveryResponse,
        outbound_delivery_client::OutboundDeliveryClient,
        outbound_delivery_server::{OutboundDelivery, OutboundDeliveryServer},
    };
    use tokio::{net::TcpListener, sync::Notify};
    use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
    use tokio_util::sync::CancellationToken;
    use tonic::transport::Server;

    use super::*;
    use crate::interceptors::{AllowAllAuthenticator, Authenticator};

    #[derive(Debug)]
    struct HeldDelivery {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl OutboundDelivery for HeldDelivery {
        async fn deliver(
            &self,
            request: tonic::Request<OutboundDeliveryRequest>,
        ) -> Result<tonic::Response<OutboundDeliveryResponse>, Status> {
            assert_eq!(request.metadata().get("x-peer-test").unwrap(), "retirement");
            self.calls.fetch_add(1, Ordering::SeqCst);
            let body = request.into_inner();
            if body.source_run_key == b"held" {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(tonic::Response::new(OutboundDeliveryResponse {
                target_run_id: Some(body.source_run_key),
                ..Default::default()
            }))
        }
    }

    fn delivery_request(key: &[u8]) -> tonic::Request<OutboundDeliveryRequest> {
        let mut request = tonic::Request::new(OutboundDeliveryRequest {
            source_run_key: key.to_vec(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-peer-test", "retirement".parse().unwrap());
        request
    }

    #[tokio::test]
    async fn retiring_connection_retries_unsent_call() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let age = Duration::from_millis(500);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let authority = listener.local_addr().unwrap().to_string();
            let accepted = Arc::new(AtomicUsize::new(0));
            let accept_count = accepted.clone();
            let incoming = TcpListenerStream::new(listener).map(move |stream| {
                if stream.is_ok() {
                    accept_count.fetch_add(1, Ordering::SeqCst);
                }
                stream
            });
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let calls = Arc::new(AtomicUsize::new(0));
            let service = HeldDelivery {
                entered: entered.clone(),
                release: release.clone(),
                calls: calls.clone(),
            };
            let stop = CancellationToken::new();
            let stopping = stop.clone();
            let server = tokio::spawn(async move {
                Server::builder()
                    .max_connection_age(age)
                    .add_service(OutboundDeliveryServer::new(service))
                    .serve_with_incoming_shutdown(incoming, stopping.cancelled())
                    .await
                    .unwrap();
            });
            let channels = PeerChannels::default();
            let mut held_client = OutboundDeliveryClient::new(channels.get(&authority).unwrap());
            let mut held =
                tokio::spawn(async move { held_client.deliver(delivery_request(b"held")).await });
            entered.notified().await;
            assert_eq!(accepted.load(Ordering::SeqCst), 1);
            assert!(
                tokio::time::timeout(age + Duration::from_secs(1), &mut held)
                    .await
                    .is_err()
            );
            let mut client = OutboundDeliveryClient::new(channels.get(&authority).unwrap());
            let response = client
                .deliver(delivery_request(b"next"))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(response.target_run_id, Some(b"next".to_vec()));
            assert_eq!(accepted.load(Ordering::SeqCst), 2);
            assert!(!held.is_finished());
            release.notify_one();
            let response = held.await.unwrap().unwrap().into_inner();
            assert_eq!(response.target_run_id, Some(b"held".to_vec()));
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            stop.cancel();
            server.await.unwrap();
        })
        .await
        .expect("connection retirement and retry must finish within eight seconds");
    }

    #[test]
    fn ordinary_errors_do_not_allow_replay() {
        assert!(!canceled_before_send(&Status::cancelled(
            "connection closed"
        )));
        assert!(!canceled_before_send(&Status::unavailable(
            "peer unavailable"
        )));
        assert!(!canceled_before_send(&std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection closed",
        )));
    }

    #[tokio::test]
    async fn worker_history_forwarding_preserves_only_the_admitted_build() {
        let mut headers = HeaderMap::new();
        headers.insert(POLL_BUILD, "c3Bvb2Y=".parse().unwrap());
        assert!(
            poll_stamp(&start_metadata(headers.clone()))
                .unwrap()
                .is_none()
        );
        let stamp = tokeira_kernel::WorkerVersionStamp {
            build_id: "ø".into(),
            use_versioning: false,
        };
        let metadata = tokeira_runtime::scope_worker_stamp(Some(stamp.clone()), async {
            start_metadata(headers)
        })
        .await;
        assert_eq!(poll_stamp(&metadata).unwrap(), Some(stamp));
        assert!(tokeira_runtime::worker_stamp().is_none());
    }

    #[test]
    fn authentication_allowlist_does_not_copy_poll_framing() {
        let mut headers = HeaderMap::new();
        for name in [
            "authorization",
            "authorization-extras",
            "grpc-encoding",
            "grpc-accept-encoding",
            "grpc-timeout",
            "x-unrelated",
        ] {
            headers.insert(name, "synthetic".parse().unwrap());
        }
        let selected = AllowAllAuthenticator.forwarding_headers(&headers);
        assert_eq!(selected.len(), 2);
        let metadata = start_metadata(headers);
        assert!(!metadata.contains_key("grpc-encoding"));
        assert!(!metadata.contains_key("grpc-accept-encoding"));
        assert!(!metadata.contains_key("grpc-timeout"));
        assert!(metadata.contains_key("authorization"));
    }
}
