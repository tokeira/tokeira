//! Fixed connection policy for the engine's TCP listeners.
//!
//! Temporal uses plain TCP listeners (`common/rpc/rpc.go @ v1.32.0`) and Go 1.26.8
//! (`go.mod @ v1.32.0`), so Go's accepted-socket defaults are part of the baseline.
//! Tonic 0.14.9 applies its server TCP options only when it binds the listener;
//! our pre-bound listeners must apply them through [`TcpIncoming`] instead.
//! [`tcp_incoming`] does that, and keeps a listener going when an accept fails.
//!
//! The gRPC listeners also take the frontend's keepalive pings and connection age limit
//! (`service/frontend/fx.go` and `common/dynamicconfig/constants.go @ v1.32.0`),
//! including on the peer routes that share them; Temporal's separate internode
//! servers disable keepalive by default
//! (`system.enableInternodeServerKeepAlive`, `common/dynamicconfig/constants.go
//! @ v1.32.0`). At its age a connection receives a GOAWAY, finishes the calls it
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

use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use tokeira_observability::AcceptFailures;
use tokio::{
    net::{TcpListener, TcpSocket, ToSocketAddrs, lookup_host},
    time::{Instant, Sleep},
};
use tokio_stream::Stream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Server, server::TcpIncoming};

/// Disable Nagle buffering, as Go does in `newTCPConn`
/// (`src/net/tcpsock.go @ go1.26.8`).
const TCP_NODELAY: bool = true;
/// Idle time before TCP probes: `defaultTCPKeepAliveIdle`
/// (`src/net/dial.go @ go1.26.8`).
const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(15);
/// Time between TCP probes: `defaultTCPKeepAliveInterval`
/// (`src/net/dial.go @ go1.26.8`).
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Unanswered TCP probes before failure: `defaultTCPKeepAliveCount`
/// (`src/net/dial.go @ go1.26.8`).
const TCP_KEEPALIVE_RETRIES: u32 = 9;

/// Fixed frontend policy, grouped so transport tests can exercise short lifetimes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Http2Limits {
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
    max_connection_age: Duration,
}

impl Http2Limits {
    /// These limits, for a listener that asks its clients to connect again after
    /// `age`.
    pub(crate) const fn with_connection_age(self, age: Duration) -> Self {
        Self {
            max_connection_age: age,
            ..self
        }
    }
}

/// Temporal's frontend defaults, also used on the peer routes sharing our listeners.
pub(crate) const FRONTEND_HTTP2_LIMITS: Http2Limits = Http2Limits {
    // `frontend.keepAliveTime` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.32.0`).
    keepalive_interval: Duration::from_secs(60),
    // `frontend.keepAliveTimeout` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.32.0`).
    keepalive_timeout: Duration::from_secs(10),
    // `frontend.keepAliveMaxConnectionAge` (`service/frontend/fx.go`,
    // `common/dynamicconfig/constants.go @ v1.32.0`).
    max_connection_age: Duration::from_secs(5 * 60),
};

/// Connections that may wait to be accepted, as in [`TcpListener::bind`].
const LISTEN_BACKLOG: u32 = 128;

/// Take an address without accepting connections on it.
///
/// A node takes its gRPC address before it takes shards, so that one it can't
/// have ends the start in time. Nobody can connect to it until [`listen`]: Linux
/// refuses at once, and macOS drops the request, so that the caller waits until
/// it gives up. A socket that listened would accept connections in the kernel,
/// long before the node can answer: callers would wait rather than try another
/// node, and a health check that only connects would pass.
pub(crate) async fn reserve(addr: impl ToSocketAddrs) -> io::Result<TcpSocket> {
    let mut failure = None;
    for addr in lookup_host(addr).await? {
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        // As `TcpListener::bind` does: a restarted node gets its address back
        // while connections of the process before it still linger. On Windows
        // the option means something else.
        #[cfg(not(windows))]
        socket.set_reuseaddr(true)?;
        match socket.bind(addr) {
            Ok(()) => return Ok(socket),
            Err(error) => failure = Some(error),
        }
    }
    Err(failure.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the name resolves to no address",
        )
    }))
}

/// How long [`reserve_when_free`] tries, and how often.
const FREED_WITHIN: Duration = Duration::from_secs(5);
const RESERVE_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// [`reserve`] an address that the process before this one may still have.
///
/// 0.9.1 closes the listener for completions before it releases its claim, but
/// in a task that nobody waits for. A successor on the same host can therefore
/// have the claim an instant before the address is free, so for [`FREED_WITHIN`]
/// it tries again. `ending` ends that sooner, and the error stays.
pub(crate) async fn reserve_when_free(
    addr: impl ToSocketAddrs,
    ending: &CancellationToken,
) -> io::Result<TcpSocket> {
    let began = Instant::now();
    loop {
        match reserve(&addr).await {
            Err(error)
                if error.kind() == io::ErrorKind::AddrInUse
                    && began.elapsed() < FREED_WITHIN
                    && !ending.is_cancelled() => {}
            answer => return answer,
        }
        tokio::select! {
            () = ending.cancelled() => {}
            () = tokio::time::sleep(RESERVE_RETRY_INTERVAL) => {}
        }
    }
}

/// Accept connections on a reserved address.
///
/// This fails if another process listens there by now. On macOS a reservation
/// keeps others off the address. On Linux it doesn't: another process that sets
/// `SO_REUSEADDR` too, as most servers do, may bind the address and listen on
/// it at any time until this one listens (socket(7)).
pub(crate) fn listen(socket: TcpSocket) -> io::Result<TcpListener> {
    socket.listen(LISTEN_BACKLOG)
}

/// The connections of `listener`, each with Go's socket defaults, including
/// those that carry HTTP/1. It gives no error and never ends: see [`Accepted`].
pub(crate) fn tcp_incoming(listener: TcpListener) -> Accepted<TcpIncoming> {
    let name = match listener.local_addr() {
        Ok(addr) => format!("the listener on {addr}"),
        Err(_) => "a listener".to_owned(),
    };
    let incoming = TcpIncoming::from(listener)
        .with_nodelay(Some(TCP_NODELAY))
        .with_keepalive(Some(TCP_KEEPALIVE_IDLE))
        .with_keepalive_interval(Some(TCP_KEEPALIVE_INTERVAL))
        .with_keepalive_retries(Some(TCP_KEEPALIVE_RETRIES));
    Accepted::new(incoming, name)
}

/// The connections that `incoming` accepts. A failed accept is noted and waited
/// out here, and never passed on.
///
/// Whoever serves the connections would go on at once: tonic 0.14.9 does so for
/// every error, and logs it only at its trace level
/// (`src/transport/server/mod.rs`, `serve_internal`). In a process without a free
/// file that keeps a processor busy, and nobody learns why callers wait. Temporal's
/// server waits as well: grpc-go for 5 ms at first and up to a second
/// (`server.go:932-948 @ v1.83.2`). The wait is part of the stream, so a server
/// that stops and drops it ends the wait too.
#[derive(Debug)]
pub(crate) struct Accepted<S> {
    incoming: S,
    failures: AcceptFailures,
    /// The wait after a failure, while it lasts.
    wait: Option<Pin<Box<Sleep>>>,
}

impl<S> Accepted<S> {
    fn new(incoming: S, listener: String) -> Self {
        Self {
            incoming,
            failures: AcceptFailures::new(listener),
            wait: None,
        }
    }
}

impl<S, T> Stream for Accepted<S>
where
    S: Stream<Item = io::Result<T>> + Unpin,
{
    /// Always `Ok`. It is a result because tonic takes a stream of results.
    type Item = io::Result<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(wait) = &mut this.wait {
                ready!(wait.as_mut().poll(cx));
                this.wait = None;
            }
            match ready!(Pin::new(&mut this.incoming).poll_next(cx)) {
                Some(Err(error)) => {
                    let wait = this.failures.note(&error);
                    this.wait = wait.map(|wait| Box::pin(tokio::time::sleep(wait)));
                }
                accepted => return Poll::Ready(accepted),
            }
        }
    }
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
pub(crate) mod tests {
    use std::{
        future::{Future, ready},
        io,
        net::SocketAddr,
        pin::{Pin, pin},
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
        service::Routes,
        transport::server::{Connected, TcpConnectInfo},
    };
    use tower::{Service, layer::layer_fn};

    use super::*;

    /// Run `meanwhile` and check that nobody accepts a connection to `addr`
    /// before it ends.
    ///
    /// On macOS a caller waits for seconds before it learns that, so this
    /// doesn't wait for it. Instead `meanwhile` must make a loopback connection
    /// of its own. The one to `addr` was asked for earlier, so it would be there
    /// by then if the address listened.
    pub(crate) async fn accepts_nobody<T>(
        addr: SocketAddr,
        meanwhile: impl Future<Output = T>,
    ) -> T {
        let mut connecting = pin!(TcpStream::connect(addr));
        // This sends the request.
        let mut connected = by_now(&mut connecting).await;
        let result = meanwhile.await;
        if connected.is_none() {
            connected = by_now(&mut connecting).await;
        }
        if let Some(connected) = connected {
            let error = connected.expect_err("nobody listens");
            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        }
        result
    }

    async fn by_now<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
        tokio::select! {
            biased;
            output = future => Some(output),
            () = ready(()) => None,
        }
    }

    async fn connect(listener: &TcpListener) {
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        connected.unwrap();
        accepted.unwrap();
    }

    /// `EMFILE`, on Linux as on macOS.
    fn no_free_file<T>() -> io::Result<T> {
        Err(io::Error::from_raw_os_error(24))
    }

    #[tokio::test(start_paused = true)]
    async fn a_listener_goes_on_after_connections_it_could_not_accept() {
        let reset = || Err(io::ErrorKind::ConnectionReset.into());
        let connections = [
            reset(),
            Ok(1),
            no_free_file(),
            reset(),
            no_free_file(),
            Ok(2),
        ];
        let mut accepted = Accepted::new(tokio_stream::iter(connections), "a listener".to_owned());
        let began = tokio::time::Instant::now();

        assert_eq!(accepted.next().await.unwrap().unwrap(), 1);
        assert_eq!(began.elapsed(), Duration::ZERO, "one connection's error");
        assert_eq!(accepted.next().await.unwrap().unwrap(), 2);
        assert_eq!(began.elapsed(), Duration::from_millis(200));
        assert!(accepted.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_a_server_that_waits_to_accept() {
        let none = tokio_stream::iter(std::iter::repeat_with(no_free_file::<TcpStream>));
        let accepted = Accepted::new(none, "a listener".to_owned());
        let began = tokio::time::Instant::now();
        // In the middle of a wait.
        let stop = tokio::time::sleep(Duration::from_millis(250));
        Server::builder()
            .serve_with_incoming_shutdown(Routes::default(), accepted, stop)
            .await
            .unwrap();
        assert_eq!(began.elapsed(), Duration::from_millis(250));
    }

    #[tokio::test]
    async fn a_reserved_address_accepts_nobody_until_it_listens() {
        let socket = reserve("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        accepts_nobody(addr, connect(&other)).await;

        let listener = listen(socket).unwrap();
        connect(&listener).await;
        let taken = reserve(addr).await.unwrap_err();
        assert_eq!(taken.kind(), io::ErrorKind::AddrInUse);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_the_tries_for_an_address() {
        let old = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (addr, ending) = (old.local_addr().unwrap(), CancellationToken::new());
        let began = tokio::time::Instant::now();
        let stop = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            ending.cancel();
        };
        let (tried, ()) = tokio::join!(reserve_when_free(addr, &ending), stop);
        assert_eq!(tried.unwrap_err().kind(), io::ErrorKind::AddrInUse);
        assert_eq!(began.elapsed().as_secs(), 1);
    }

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
