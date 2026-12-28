//! What answers at a successor's address until the real server does.
//!
//! Many platforms stop the old process only when the new one is ready. One that
//! listened only after it had taken over would never be ready, so the old one
//! would never be stopped. A successor therefore listens as soon as it is
//! prepared.
//!
//! The real server can't answer yet. Its build reads namespaces, endpoints and
//! settings that the old process may still change, and it writes. So a stand-in
//! answers every call for a service that the server will have with the
//! `UNAVAILABLE` of a shard without an owner, after which clients try again.
//! For any other service it gives the server's own answer: load balancers probe
//! with such a call and compare the status, which must not change when the
//! server comes.
//!
//! Both have a handle of one listening socket, which never closes in between.
//! The queue of connections that wait to be accepted belongs to the socket, so
//! nobody is refused while the two change places ([`StandIn::leave`]).

use std::{
    convert::Infallible,
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use anyhow::{Context as _, Result};
use http::{Method, Request, Response, StatusCode, header};
use tokeira_edge::SHARD_UNAVAILABLE;
use tokeira_proto::{internal::runtime, public};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};
use tokio_stream::StreamExt as _;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::{
    Status,
    body::Body,
    server::NamedService,
    service::Routes,
    transport::{
        Server,
        server::{Connected, TcpConnectInfo},
    },
};
use tonic_web::GrpcWebLayer;
use tower::{Service, layer::layer_fn};
use tower_http::cors::CorsLayer;
use tracing::{info, warn};

use crate::connection::{self, FRONTEND_HTTP2_LIMITS};

/// How long the stand-in's connections may stay open once the server accepts
/// its own. The stand-in has no long call, so this is for clients that have
/// asked only half of a question, or have gone without a word.
const LAST_CONNECTIONS: Duration = Duration::from_secs(1);

/// How long a client may stay on one connection to the stand-in. An HTTP/2
/// client keeps a connection until it ends, and nothing gets through on this
/// one. A balancer that spreads connections over the old process and this one
/// would leave such a client without an answer for as long as the server lets a
/// connection live, which is five minutes. Now it can come to the old process
/// with its next connection.
const CONNECTION_AGE: Duration = Duration::from_secs(3);

/// The gRPC services of a listener, in the order in which [`ListenerRoutes`]
/// gets them.
pub(crate) const SERVED: [&str; 13] = [
    public::WORKFLOW_SERVICE_NAME,
    public::OPERATOR_SERVICE_NAME,
    public::ADMIN_SERVICE_NAME,
    runtime::workflow_task_dispatch_server::SERVICE_NAME,
    runtime::activity_task_dispatch_server::SERVICE_NAME,
    runtime::outbound_delivery_server::SERVICE_NAME,
    runtime::batch_delivery_server::SERVICE_NAME,
    runtime::schedule_delivery_server::SERVICE_NAME,
    runtime::nexus_completion_delivery_server::SERVICE_NAME,
    runtime::nexus_task_dispatch_server::SERVICE_NAME,
    runtime::query_task_dispatch_server::SERVICE_NAME,
    tonic_reflection::pb::v1::server_reflection_server::SERVICE_NAME,
    tonic_reflection::pb::v1alpha::server_reflection_server::SERVICE_NAME,
];

/// The gRPC services of the real server, with their names.
#[derive(Debug, Default)]
pub(crate) struct ListenerRoutes {
    routes: Routes,
    names: Vec<&'static str>,
}

impl ListenerRoutes {
    pub(crate) fn with<S>(self, service: S) -> Self
    where
        S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let Self { routes, mut names } = self;
        names.push(S::NAME);
        Self {
            routes: routes.add_service(service),
            names,
        }
    }

    pub(crate) fn finish(self) -> Routes {
        // One that is missing there would be unknown to a client of a successor,
        // which doesn't try again after that.
        debug_assert_eq!(self.names, SERVED, "the stand-in's list of the services");
        self.routes
    }
}

/// Answers at an address until [`Self::leave`].
///
/// It ends when it is dropped before that.
#[derive(Debug)]
pub(crate) struct StandIn {
    /// Gone once the stand-in has left. The socket listens for as long as anyone
    /// has a handle of it, so one that was kept here would let clients connect
    /// to a server that is stopping and accepts nobody any more.
    socket: Mutex<Option<std::net::TcpListener>>,
    addr: SocketAddr,
    /// Cancelled when the server accepts connections in the stand-in's place.
    leaving: CancellationToken,
    /// Cancelled when none of the stand-in's connections may go on.
    cut: CancellationToken,
}

impl StandIn {
    /// Listen on `addr` and answer there.
    pub(crate) async fn listen(addr: SocketAddr) -> Result<Self> {
        let opened = async {
            let socket = connection::listen(connection::reserve(addr).await?)?.into_std()?;
            let accepted = TcpListener::from_std(socket.try_clone()?)?;
            Ok::<_, io::Error>((socket.local_addr()?, socket, accepted))
        };
        let (addr, socket, listener) = opened
            .await
            .with_context(|| format!("failed to listen on {addr}"))?;
        let stand_in = Self {
            socket: Mutex::new(Some(socket)),
            addr,
            leaving: CancellationToken::new(),
            cut: CancellationToken::new(),
        };
        tokio::spawn(answer(
            listener,
            stand_in.leaving.clone(),
            stand_in.cut.clone(),
        ));
        Ok(stand_in)
    }

    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The server's own handle of the socket. Whoever accepts on it before
    /// [`Self::leave`] shares the connections with the stand-in, and nobody gets
    /// one after that.
    pub(crate) fn listener(&self) -> io::Result<TcpListener> {
        match &*self.lock() {
            Some(socket) => TcpListener::from_std(socket.try_clone()?),
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<std::net::TcpListener>> {
        self.socket
            .lock()
            .expect("the lock on the stand-in's socket is poisoned")
    }

    /// Accept no further connection, and end those there are. HTTP/2 clients are
    /// told so and connect again, to the server. What is left after
    /// [`LAST_CONNECTIONS`] is cut.
    ///
    /// This doesn't wait for any of it, so the server accepts at once. A
    /// connection that arrives in this moment can still go to the stand-in,
    /// which tells it to come again.
    pub(crate) fn leave(&self) {
        self.lock().take();
        self.leaving.cancel();
    }
}

impl Drop for StandIn {
    fn drop(&mut self) {
        if !self.leaving.is_cancelled() {
            self.cut.cancel();
        }
    }
}

/// Serve `listener` until `leaving` or `cut`.
async fn answer(listener: TcpListener, leaving: CancellationToken, cut: CancellationToken) {
    let refused = Arc::new(AtomicU64::new(0));
    let (calls, requests) = (Arc::clone(&refused), Arc::clone(&refused));
    let connections = connection::tcp_incoming(listener).map({
        let cut = cut.clone();
        move |accepted| {
            accepted.map(|stream| Connection {
                stream,
                cut: Box::pin(cut.clone().cancelled_owned()),
            })
        }
    });
    let limits = FRONTEND_HTTP2_LIMITS.with_connection_age(CONNECTION_AGE);
    let serving = connection::apply_client_limits(Server::builder(), limits)
        .accept_http1(true)
        .layer(layer_fn(move |calls| HttpRefusal {
            calls,
            refused: Arc::clone(&requests),
        }))
        .layer(CorsLayer::permissive())
        .layer(GrpcWebLayer::new())
        .serve_with_incoming_shutdown(
            CallRefusal {
                refused: calls,
                others: Routes::default(),
            },
            connections,
            leaving.clone().cancelled_owned(),
        );
    let mut serving = pin!(serving);
    let served = tokio::select! {
        biased;
        () = cut.cancelled() => return,
        served = &mut serving => served,
        () = async {
            leaving.cancelled().await;
            tokio::time::sleep(LAST_CONNECTIONS).await;
        } => {
            cut.cancel();
            serving.await
        }
    };
    let refused = refused.load(Ordering::Relaxed);
    match served {
        Ok(()) => info!(
            refused,
            "the server answers now; until then every call was refused as one to try again"
        ),
        // Before the server comes, the address goes on accepting connections
        // that nobody answers. Nothing in the serving can fail but the building
        // of an answer, which has no input.
        Err(error) => warn!(refused, %error, "answering in the server's place failed"),
    }
}

fn is_grpc<B>(request: &Request<B>) -> bool {
    request
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|kind| kind.as_bytes().starts_with(b"application/grpc"))
}

/// Whether a browser asks if it may send a request, as it does before each
/// gRPC-web call to another site.
fn is_preflight<B>(request: &Request<B>) -> bool {
    request.method() == Method::OPTIONS
        && request
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD)
}

type Answer<E> = Pin<Box<dyn Future<Output = Result<Response<Body>, E>> + Send>>;

/// Answers a request that isn't a gRPC call, so one to the JSON API or to a
/// Nexus endpoint, with an empty 503. `calls` gets the others.
#[derive(Clone, Debug)]
struct HttpRefusal<S> {
    calls: S,
    refused: Arc<AtomicU64>,
}

impl<S> Service<Request<Body>> for HttpRefusal<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Answer<S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.calls.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if is_grpc(&request) || is_preflight(&request) {
            return Box::pin(self.calls.call(request));
        }
        self.refused.fetch_add(1, Ordering::Relaxed);
        let mut refusal = Response::new(Body::empty());
        *refusal.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        Box::pin(std::future::ready(Ok(refusal)))
    }
}

/// Answers a call for one of [`SERVED`]. `others` are routes without a service,
/// which answer as the server does for a service that it hasn't.
#[derive(Clone, Debug)]
struct CallRefusal {
    refused: Arc<AtomicU64>,
    others: Routes,
}

impl Service<Request<Body>> for CallRefusal {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Answer<Infallible>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Service::<Request<Body>>::poll_ready(&mut self.others, cx).map_err(|never| match never {})
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let mut path = request.uri().path().split('/');
        // A path begins with a slash, so the first part is empty.
        let service = path.nth(1).unwrap_or_default();
        if !SERVED.contains(&service) {
            let answer = self.others.call(request);
            return Box::pin(async move { answer.await.map_err(|never| match never {}) });
        }
        self.refused.fetch_add(1, Ordering::Relaxed);
        let refusal = Status::unavailable(SHARD_UNAVAILABLE).into_http();
        Box::pin(std::future::ready(Ok(refusal)))
    }
}

/// A connection that fails once `cut` is cancelled. The server library doesn't
/// end one by itself while its client leaves a request unfinished.
struct Connection {
    stream: TcpStream,
    /// Polled by each read. A connection that nothing happens on waits in one.
    cut: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl Connected for Connection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> TcpConnectInfo {
        self.stream.connect_info()
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.cut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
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

#[cfg(test)]
pub(crate) mod tests;
