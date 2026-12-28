//! A listener-backed node served over a network its caller supplies.
//!
//! `tokeirad` accepts connections on a TCP listener and dials its peers and
//! the placement controller over TCP. [`NodeTransport`] replaces all three for
//! a caller that carries the cluster's traffic over its own network, such as
//! the turmoil simulator in `tools/simulation/turmoil`. The service graph, the
//! routing and the runtime are the ones `tokeirad` builds; only the
//! connections underneath differ.
//!
//! Incoming connections arrive as one end of an in-memory pipe
//! ([`DuplexStream`]). The caller copies bytes between its own stream type and
//! the other end, so this crate needs to know nothing about that network.
//!
//! Such a node reads the time from the clock that its caller supplies, and its
//! answers say that time as well: see [`AnswerDate`].

use std::{
    fmt, io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use http::{HeaderValue, Request, Response, header::DATE};
use time::{OffsetDateTime, format_description::FormatItem, macros::format_description};
use tokeira_clock::Clock;
use tokeira_edge::PeerConnector;
use tokeira_runtime::ControllerConnection;
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    net::TcpStream,
    sync::mpsc,
};
use tonic::transport::server::{Connected, TcpConnectInfo};
use tower::{Layer, Service};

/// The connections of a node whose caller supplies its network.
///
/// Passed to [`crate::TokeiradHandle::start_in_memory_with_transport`].
pub struct NodeTransport {
    /// Each connection another host opens to this node, as one end of an
    /// in-memory pipe. The node stops accepting when the sender is dropped.
    pub incoming: mpsc::Receiver<DuplexStream>,
    /// Opens channels to peer nodes, for the owner-to-owner calls a
    /// controller-managed cluster makes.
    pub peers: PeerConnector,
    /// The node's connection to the placement controller, shared by its
    /// membership stream, its routing subscription and its questions for one
    /// bundle's owner. Present exactly when the node's configuration names a
    /// controller endpoint.
    pub controller: Option<ControllerConnection>,
}

impl fmt::Debug for NodeTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeTransport")
            .field("incoming", &self.incoming)
            .field("has_controller", &self.controller.is_some())
            .finish_non_exhaustive()
    }
}

/// One connection the node's gRPC server accepts.
///
/// tonic serves a single connection type, so production's TCP sockets and a
/// supplied network's pipes share this enum. Production keeps its socket's
/// address in the request extensions, which the HTTP API reads for the
/// caller's address; a pipe has none to report.
pub(crate) enum ServedConnection {
    Tcp(TcpStream),
    Pipe(DuplexStream),
}

impl Connected for ServedConnection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        match self {
            Self::Tcp(stream) => stream.connect_info(),
            Self::Pipe(_) => TcpConnectInfo {
                local_addr: None,
                remote_addr: None,
            },
        }
    }
}

impl AsyncRead for ServedConnection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Pipe(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ServedConnection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Pipe(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    // hyper writes vectored when the connection says it can, and a TCP socket
    // can; forwarding both keeps production's writes as they were.
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Pipe(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Pipe(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Pipe(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Pipe(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

/// The form of a date in an HTTP header (RFC 9110, section 5.6.7).
const HTTP_DATE: &[FormatItem<'_>] = format_description!(
    "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
);

/// Gives every answer from the layers below the date of a supplied clock. tonic's
/// own answer to a call whose time is up is made outside all layers, so it keeps
/// the machine's date.
///
/// hyper adds the machine's date to an answer that has none, and it can't be told
/// not to through tonic. On a supplied network that would be the one thing a node
/// sends that doesn't follow from its caller's clock. It changes when a real
/// second ends, and a header that has changed takes more bytes on the connection,
/// so two runs of one simulation would not send the same.
///
/// Without a clock an answer passes as it is, which is what `tokeirad` does.
#[derive(Clone, Debug)]
pub(crate) struct AnswerDate(pub(crate) Option<Arc<dyn Clock>>);

impl<S> Layer<S> for AnswerDate {
    type Service = DatedAnswers<S>;

    fn layer(&self, inner: S) -> Self::Service {
        DatedAnswers {
            inner,
            clock: self.0.clone(),
        }
    }
}

/// The service that [`AnswerDate`] makes of another.
#[derive(Clone, Debug)]
pub(crate) struct DatedAnswers<S> {
    inner: S,
    clock: Option<Arc<dyn Clock>>,
}

impl<S, Q, A> Service<Request<Q>> for DatedAnswers<S>
where
    S: Service<Request<Q>, Response = Response<A>>,
    S::Future: Unpin,
{
    type Response = Response<A>;
    type Error = S::Error;
    type Future = DatedAnswer<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Q>) -> Self::Future {
        DatedAnswer {
            answer: self.inner.call(request),
            clock: self.clock.clone(),
        }
    }
}

/// An answer of [`DatedAnswers`] to come.
#[derive(Debug)]
pub(crate) struct DatedAnswer<F> {
    answer: F,
    clock: Option<Arc<dyn Clock>>,
}

impl<F, A, E> Future for DatedAnswer<F>
where
    F: Future<Output = Result<Response<A>, E>> + Unpin,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut answer = ready!(Pin::new(&mut this.answer).poll(cx));
        if let (Ok(answer), Some(clock)) = (&mut answer, &this.clock) {
            answer.headers_mut().insert(DATE, http_date(clock.now()));
        }
        Poll::Ready(answer)
    }
}

/// `at`, which is in UTC as every clock's time is, as an HTTP header says it.
fn http_date(at: OffsetDateTime) -> HeaderValue {
    let date = at
        .format(HTTP_DATE)
        .expect("a time in UTC has every part that the form names");
    HeaderValue::try_from(date).expect("a date is plain ASCII")
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use time::macros::datetime;
    use tower::service_fn;

    use super::*;

    #[derive(Debug)]
    struct Stopped;

    impl Clock for Stopped {
        fn now(&self) -> OffsetDateTime {
            datetime!(2026-01-01 00:15:09.5 UTC)
        }
    }

    async fn date_of_an_answer(clock: Option<Arc<dyn Clock>>) -> Option<HeaderValue> {
        let answers =
            service_fn(|_: Request<()>| std::future::ready(Ok::<_, Infallible>(Response::new(()))));
        let answer = AnswerDate(clock).layer(answers).call(Request::new(()));
        let Ok(answer) = answer.await;
        answer.headers().get(DATE).cloned()
    }

    #[tokio::test]
    async fn an_answer_says_the_time_of_a_supplied_clock_only() {
        assert_eq!(
            date_of_an_answer(Some(Arc::new(Stopped))).await,
            Some(HeaderValue::from_static("Thu, 01 Jan 2026 00:15:09 GMT"))
        );
        assert_eq!(date_of_an_answer(None).await, None);
    }
}
