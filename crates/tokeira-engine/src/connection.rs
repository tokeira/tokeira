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
        io,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
        time::Instant,
    };

    use socket2::SockRef;
    use tokeira_proto::internal::runtime::{
        OutboundDeliveryRequest, OutboundDeliveryResponse,
        outbound_delivery_client::OutboundDeliveryClient,
        outbound_delivery_server::{OutboundDelivery, OutboundDeliveryServer},
    };
    use tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpStream,
        sync::{Notify, mpsc, oneshot},
    };
    use tokio_stream::StreamExt;
    use tonic::transport::server::{Connected, TcpConnectInfo};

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
