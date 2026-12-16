//! Fixed connection policy for the engine's TCP listeners.
//!
//! Temporal uses plain TCP listeners (`common/rpc/rpc.go @ v1.31.0`) and Go 1.26.2
//! (`go.mod @ v1.31.0`), so Go's accepted-socket defaults are part of the baseline.
//! Tonic 0.14.9 applies its server TCP options only when it binds the listener;
//! our pre-bound listeners must apply them through [`TcpIncoming`] instead.
//!
//! The gRPC listeners also take the frontend's keepalive pings and connection age limit
//! (`service/frontend/fx.go` and `common/dynamicconfig/constants.go @ v1.31.0`),
//! including on the peer routes that share them; Temporal's separate internode
//! servers disable keepalive by default
//! (`system.enableInternodeServerKeepAlive`, `common/dynamicconfig/constants.go
//! @ v1.31.0`). At its age a connection receives a GOAWAY, finishes the calls it
//! carries and closes. Node-to-node calls use [`tokeira_edge::grpc::PeerChannel`] to
//! retry once when a retiring connection cancels a call before sending it.
//! Four frontend policies are not applied:
//!
//! - The grace after the age (`frontend.keepAliveMaxConnectionAgeGrace`, 70 s). With a
//!   grace set, tonic 0.14.9 skips the GOAWAY at the age and cuts the connection at age
//!   plus grace, failing the calls in flight. Without one, a retiring connection stays
//!   open until its calls end. The longest call Tokeira holds open, `TASK_POLL_TIMEOUT`
//!   (60 s) plus 1 s of tail room in `crates/tokeira-edge/src/long_poll.rs`, ends
//!   within the grace anyway.
//! - grpc-go's ±10% jitter on the connection age: tonic takes one fixed value.
//! - The two-minute idle limit (`frontend.keepAliveMaxConnectionIdle`): tonic has none.
//! - The ping-rate policy, which refuses clients pinging more often than every ten
//!   seconds (`frontend.keepAliveMinTime`): tonic has none.
//!
//! One h2 limit has no counterpart in grpc-go, which v1.32.0's servers run on
//! (`google.golang.org/grpc` v1.83.2, `go.mod:84 @ v1.32.0`). h2 0.4.21 closes a
//! connection with `GOAWAY` `ENHANCE_YOUR_CALM` once its unread DATA frames shorter
//! than 256 bytes, each charged 256 bytes less its length, cost more than half the
//! connection's window. grpc-go has no such budget: a client whose requests wait to
//! be read is slowed by flow control instead. The listeners keep hyper's 1 MiB
//! connection window, since tonic sets none, so the budget is 512 KiB and unread
//! requests of 171 bytes or more fill the window before it runs out. Unread smaller
//! requests can still exhaust it: past about 2,000 of the smallest, or 6,000 of
//! 170 bytes, the client loses its connection. hyper offers no setting for the
//! budget. grpc-go's own windows, 64 KiB grown by bandwidth estimation, are not
//! copied: under h2 that start would cut the budget to 32 KiB.

use std::time::Duration;

use tokio::net::TcpListener;
use tonic::transport::{Server, server::TcpIncoming};

/// Disable Nagle buffering, as Go does in `newTCPConn`
/// (`src/net/tcpsock.go @ go1.26.2`).
const TCP_NODELAY: bool = true;
/// Idle time before TCP probes: `defaultTCPKeepAliveIdle`
/// (`src/net/dial.go @ go1.26.2`).
const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(15);
/// Time between TCP probes: `defaultTCPKeepAliveInterval`
/// (`src/net/dial.go @ go1.26.2`).
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Unanswered TCP probes before failure: `defaultTCPKeepAliveCount`
/// (`src/net/dial.go @ go1.26.2`).
const TCP_KEEPALIVE_RETRIES: u32 = 9;

/// Fixed frontend policy, grouped so transport tests can exercise short lifetimes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Http2Limits {
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
    max_connection_age: Duration,
}

/// Temporal's frontend defaults, also used on the peer routes sharing our listeners.
pub(crate) const FRONTEND_HTTP2_LIMITS: Http2Limits = Http2Limits {
    // `frontend.keepAliveTime` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.31.0`).
    keepalive_interval: Duration::from_secs(60),
    // `frontend.keepAliveTimeout` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.31.0`).
    keepalive_timeout: Duration::from_secs(10),
    // `frontend.keepAliveMaxConnectionAge` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.31.0`).
    max_connection_age: Duration::from_secs(5 * 60),
};

/// Apply Go's socket defaults to every accepted TCP stream, including HTTP/1.
pub(crate) fn tcp_incoming(listener: TcpListener) -> TcpIncoming {
    TcpIncoming::from(listener)
        .with_nodelay(Some(TCP_NODELAY))
        .with_keepalive(Some(TCP_KEEPALIVE_IDLE))
        .with_keepalive_interval(Some(TCP_KEEPALIVE_INTERVAL))
        .with_keepalive_retries(Some(TCP_KEEPALIVE_RETRIES))
}

/// Apply frontend pings and connection retirement without altering the layer stack.
/// Production callers use fixed values, not operator settings. No grace is set: see
/// the module documentation.
pub(crate) fn apply_client_limits<L>(server: Server<L>, limits: Http2Limits) -> Server<L> {
    server
        .http2_keepalive_interval(Some(limits.keepalive_interval))
        .http2_keepalive_timeout(Some(limits.keepalive_timeout))
        .max_connection_age(limits.max_connection_age)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        io,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll},
        time::Instant,
    };

    use http::Request;
    use prost::Message as _;
    use socket2::SockRef;
    use tokeira_proto::internal::runtime::{
        OutboundDeliveryRequest, OutboundDeliveryResponse,
        outbound_delivery_client::OutboundDeliveryClient,
        outbound_delivery_server::{OutboundDelivery, OutboundDeliveryServer},
    };
    use tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpStream,
        sync::{Notify, mpsc, oneshot, watch},
        task::JoinSet,
    };
    use tokio_stream::StreamExt;
    use tonic::{
        body::Body,
        transport::server::{Connected, TcpConnectInfo},
    };
    use tower::{Service, layer::layer_fn};

    use super::*;

    #[derive(Debug)]
    struct DropObservedIo {
        stream: TcpStream,
        accepted_at: Instant,
        dropped: mpsc::UnboundedSender<Duration>,
    }

    impl Drop for DropObservedIo {
        fn drop(&mut self) {
            let _ = self.dropped.send(self.accepted_at.elapsed());
        }
    }

    impl Connected for DropObservedIo {
        type ConnectInfo = TcpConnectInfo;

        fn connect_info(&self) -> Self::ConnectInfo {
            self.stream.connect_info()
        }
    }

    impl AsyncRead for DropObservedIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for DropObservedIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.stream).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }

    /// Holds each call until the test releases it.
    #[derive(Debug)]
    struct HeldDelivery {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[tonic::async_trait]
    impl OutboundDelivery for HeldDelivery {
        async fn deliver(
            &self,
            _request: tonic::Request<OutboundDeliveryRequest>,
        ) -> Result<tonic::Response<OutboundDeliveryResponse>, tonic::Status> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(tonic::Response::new(OutboundDeliveryResponse::default()))
        }
    }

    #[derive(Debug)]
    struct Ack;

    #[tonic::async_trait]
    impl OutboundDelivery for Ack {
        async fn deliver(
            &self,
            _request: tonic::Request<OutboundDeliveryRequest>,
        ) -> Result<tonic::Response<OutboundDeliveryResponse>, tonic::Status> {
            Ok(tonic::Response::new(OutboundDeliveryResponse::default()))
        }
    }

    /// Opens once `open_at` requests have arrived, or when the client gives up.
    #[derive(Debug)]
    struct Gate {
        arrived: AtomicUsize,
        open_at: usize,
        open: watch::Sender<bool>,
    }

    impl Gate {
        fn arrive(&self) {
            if self.arrived.fetch_add(1, Ordering::SeqCst) + 1 >= self.open_at {
                self.open.send_replace(true);
            }
        }

        async fn opened(&self) {
            let mut open = self.open.subscribe();
            let _ = open.wait_for(|open| *open).await;
        }
    }

    /// Holds each request at the gate before tonic reads its body, so its DATA
    /// frame stays in h2's receive buffer, as on a server too busy to read it.
    #[derive(Clone, Debug)]
    struct HoldUnread<S> {
        inner: S,
        gate: Arc<Gate>,
    }

    impl<S> Service<Request<Body>> for HoldUnread<S>
    where
        S: Service<Request<Body>> + Clone + Send + 'static,
        S::Future: Send,
    {
        type Response = S::Response;
        type Error = S::Error;
        type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            let clone = self.inner.clone();
            let mut ready = std::mem::replace(&mut self.inner, clone);
            let gate = self.gate.clone();
            Box::pin(async move {
                gate.arrive();
                gate.opened().await;
                ready.call(request).await
            })
        }
    }

    /// Sends `calls` concurrent unary requests on one connection, each one DATA
    /// frame of `frame_len` bytes, to a server that reads none of them until all
    /// have arrived. Returns the calls that failed.
    async fn unread_burst(server: Server, calls: usize, frame_len: usize) -> Vec<tonic::Status> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let gate = Arc::new(Gate {
            arrived: AtomicUsize::new(0),
            open_at: calls,
            open: watch::channel(false).0,
        });
        let held = gate.clone();
        let (stop, stopping) = oneshot::channel::<()>();
        let server = tokio::spawn(
            server
                .layer(layer_fn(move |inner| HoldUnread {
                    inner,
                    gate: held.clone(),
                }))
                .add_service(OutboundDeliveryServer::new(Ack))
                .serve_with_incoming_shutdown(tcp_incoming(listener), async {
                    let _ = stopping.await;
                }),
        );
        let client = OutboundDeliveryClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        // A gRPC message's frame is its five-byte length prefix and the message.
        let request = (0..frame_len)
            .map(|key_len| OutboundDeliveryRequest {
                source_run_key: vec![0; key_len],
                ..OutboundDeliveryRequest::default()
            })
            .find(|request| 5 + request.encoded_len() == frame_len)
            .expect("a key length gives the frame length");
        let mut sent = JoinSet::new();
        for _ in 0..calls {
            let mut client = client.clone();
            let request = request.clone();
            sent.spawn(async move { client.deliver(request).await });
        }
        let mut failed = Vec::new();
        while let Some(call) = sent.join_next().await {
            if let Err(status) = call.unwrap() {
                // A closed connection never delivers the rest, so stop holding.
                gate.open.send_replace(true);
                failed.push(status);
            }
        }
        drop(client);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        failed
    }

    async fn production_burst(calls: usize, frame_len: usize) -> Vec<tonic::Status> {
        tokio::time::timeout(
            Duration::from_secs(30),
            unread_burst(
                apply_client_limits(Server::builder(), FRONTEND_HTTP2_LIMITS),
                calls,
                frame_len,
            ),
        )
        .await
        .expect("the burst must end within thirty seconds")
    }

    // 6,000 unread 201-byte requests are more than the 1 MiB window holds.
    #[tokio::test]
    async fn unread_requests_past_the_window_wait_for_flow_control() {
        let failed = production_burst(6_000, 201).await;
        assert!(
            failed.is_empty(),
            "{} calls failed, first: {:?}",
            failed.len(),
            failed.first()
        );
    }

    // 2,000 unread 64-byte requests charge 384,000 bytes: past h2 0.4.16's fixed
    // budget and an adaptive window's first one, within half the 1 MiB window.
    #[tokio::test]
    async fn the_connection_holds_two_thousand_unread_small_requests() {
        let failed = production_burst(2_000, 64).await;
        assert!(
            failed.is_empty(),
            "{} calls failed, first: {:?}",
            failed.len(),
            failed.first()
        );
    }

    #[tokio::test]
    async fn connection_retires_at_max_age_after_its_calls() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let limits = Http2Limits {
                max_connection_age: Duration::from_secs(1),
                ..FRONTEND_HTTP2_LIMITS
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (dropped, mut drops) = mpsc::unbounded_channel();
            let incoming = tcp_incoming(listener).map(move |stream| {
                stream.map(|stream| DropObservedIo {
                    stream,
                    accepted_at: Instant::now(),
                    dropped: dropped.clone(),
                })
            });
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let service = HeldDelivery {
                entered: entered.clone(),
                release: release.clone(),
            };
            let (stop, stopping) = oneshot::channel();
            let server = tokio::spawn(async move {
                apply_client_limits(Server::builder(), limits)
                    .add_service(OutboundDeliveryServer::new(service))
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = stopping.await;
                    })
                    .await
                    .unwrap();
            });
            // The test keeps its client open, so only the server can close the connection.
            let client = OutboundDeliveryClient::connect(format!("http://{address}"))
                .await
                .unwrap();
            let mut held_client = client.clone();
            let held = tokio::spawn(async move {
                held_client
                    .deliver(OutboundDeliveryRequest::default())
                    .await
            });
            entered.notified().await;
            let past_age = limits.max_connection_age + Duration::from_millis(500);
            assert!(
                tokio::time::timeout(past_age, drops.recv()).await.is_err(),
                "a call in flight must keep its retiring connection open"
            );
            release.notify_one();
            held.await.unwrap().unwrap();
            let lifetime = drops.recv().await.unwrap();
            assert!(lifetime >= past_age, "retired after {lifetime:?}");
            drop(client);
            stop.send(()).unwrap();
            server.await.unwrap();
        })
        .await
        .expect("connection retirement must finish within eight seconds");
    }

    #[tokio::test]
    async fn accepted_connections_have_tcp_options() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut incoming = tcp_incoming(listener);
        let _client = TcpStream::connect(address).await.unwrap();
        let stream = incoming.next().await.unwrap().unwrap();
        assert!(stream.nodelay().unwrap());
        let socket = SockRef::from(&stream);
        assert!(socket.keepalive().unwrap());
        #[cfg(not(any(
            windows,
            target_os = "haiku",
            target_os = "openbsd",
            target_os = "vita"
        )))]
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(15)
        );
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            assert_eq!(
                socket.tcp_keepalive_interval().unwrap(),
                Duration::from_secs(15)
            );
            assert_eq!(socket.tcp_keepalive_retries().unwrap(), 9);
        }
    }
}
