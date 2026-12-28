//! Calls that wait for a connection to the same node.
//!
//! A channel connects for the call at the head of its line. If that fails, only this call
//! gets the error, and the next one makes the channel connect again. At an address that
//! doesn't answer each try takes five seconds, so the twentieth call would learn of the
//! first failure after 100 seconds.
//!
//! In a [`Line`] all calls that still wait get the error of the first one. That suits a
//! caller that goes on trying until its time is over. One that gives up after a few tries
//! would use them all up at once, so no call joins a line unless its caller says so.
//!
//! A call that has left the node stays open whatever happens to the line. It may be on an
//! older connection that still works, and the other node may be at work on it. A
//! [`Departure`] tells the two apart.

use std::{
    error::Error as _,
    future::{Future, pending},
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::{Frame, SizeHint};
use tokio::{sync::watch, time::Instant};
use tonic::{Status, body::Body};

/// How long a failure answers for new calls as well. Less than the second after which the
/// runtime sends a Nexus task again, so that this next call makes a new try.
const REMEMBERED: Duration = Duration::from_millis(900);

/// Whether a call has left this node. As long as it hasn't, the other node knows nothing
/// of it and the caller can take it back.
///
/// It goes with the request as an extension. The transport asks for the message only when
/// it has a connection, and the call counts as gone from then on.
#[derive(Clone, Debug, Default)]
pub(super) struct Departure(Arc<OnceLock<Way>>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Left,
    TakenBack,
}

impl Departure {
    /// Take the call back. `false` if it has left already.
    pub(super) fn take_back(&self) -> bool {
        *self.0.get_or_init(|| Way::TakenBack) == Way::TakenBack
    }

    fn leave(&self) -> bool {
        *self.0.get_or_init(|| Way::Left) == Way::Left
    }

    /// The call's message, which leaves unless the call was taken back before.
    pub(super) fn message(self, bytes: Bytes) -> Body {
        Body::new(Message {
            departure: self,
            bytes: Full::new(bytes),
        })
    }
}

struct Message {
    departure: Departure,
    bytes: Full<Bytes>,
}

impl hyper::body::Body for Message {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if !self.departure.leave() {
            return Poll::Ready(Some(Err(Status::cancelled("the call was taken back"))));
        }
        Pin::new(&mut self.bytes)
            .poll_frame(cx)
            .map_err(|never| match never {})
    }

    fn is_end_stream(&self) -> bool {
        self.bytes.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.bytes.size_hint()
    }
}

/// The calls that wait for one channel to connect. A channel gets a new line, and the
/// line a new channel, when a failure is forgotten.
#[derive(Clone, Debug)]
pub(super) struct Line(Arc<watch::Sender<Option<Failure>>>);

#[derive(Debug)]
struct Failure {
    status: Status,
    forgotten: Instant,
}

impl Default for Line {
    fn default() -> Self {
        Self(Arc::new(watch::channel(None).0))
    }
}

impl Line {
    /// Whether the line has failed and new calls need another one.
    pub(super) fn is_over(&self) -> bool {
        let failure = self.0.borrow();
        failure
            .as_ref()
            .is_some_and(|failure| failure.forgotten <= Instant::now())
    }

    /// Make `call`, whose request carries `departure`. If the channel fails to connect
    /// for this call or another one of the line, it ends with that error.
    pub(super) async fn run<T>(
        &self,
        departure: &Departure,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let began = Instant::now();
        tokio::select! {
            biased;
            status = async {
                let status = self.failed().await;
                if !departure.take_back() {
                    pending::<()>().await;
                }
                status
            } => Err(status),
            result = call => {
                // A status that the other node sent has no source.
                if let Err(status) = &result
                    && status.source().is_some()
                    && departure.take_back()
                {
                    // An address that refuses at once may accept a moment later, and is
                    // asked again as soon as it was before. So the memory is no longer
                    // than the wait that it saves.
                    let remembered = began.elapsed().min(REMEMBERED);
                    self.0.send_replace(Some(Failure {
                        status: status.clone(),
                        forgotten: Instant::now() + remembered,
                    }));
                }
                result
            }
        }
    }

    /// The error of the line, as soon as it has one.
    async fn failed(&self) -> Status {
        let mut changes = self.0.subscribe();
        loop {
            if let Some(failure) = &*changes.borrow_and_update() {
                return failure.status.clone();
            }
            if changes.changed().await.is_err() {
                // The line owns the sender and outlives this borrow.
                pending::<()>().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{future::ready, io};

    use http_body_util::BodyExt;
    use tokio::time::timeout;

    use super::*;

    /// Let the paused clock run for `time`.
    async fn pass(time: Duration) {
        let _ = timeout(time, pending::<()>()).await;
    }

    fn no_connection() -> Status {
        let error = io::Error::from(io::ErrorKind::ConnectionRefused);
        let status = Status::from_error(Box::new(error));
        assert!(status.source().is_some());
        status
    }

    #[tokio::test]
    async fn a_call_leaves_or_is_taken_back() {
        let departure = Departure::default();
        let message = departure.clone().message("task".into());
        assert_eq!(message.collect().await.unwrap().to_bytes(), "task");
        assert!(!departure.take_back());

        let departure = Departure::default();
        let message = departure.clone().message("task".into());
        assert!(departure.take_back());
        assert!(message.collect().await.is_err());
        assert!(departure.take_back());
    }

    // A call on the connection before this one is still open when the new one fails.
    #[tokio::test(start_paused = true)]
    async fn a_failure_ends_the_calls_that_have_not_left() {
        const DIAL: Duration = Duration::from_secs(5);
        let line = Line::default();
        let began = Instant::now();
        let gone = Departure::default();
        assert!(gone.leave());
        let head = Departure::default();
        let waiting = Departure::default();
        let (open, head, waiting) = tokio::join!(
            line.run(&gone, async {
                pass(DIAL * 2).await;
                Ok("answer")
            }),
            line.run(&head, async {
                pass(DIAL).await;
                Err::<(), _>(no_connection())
            }),
            async {
                let result = line.run(&waiting, pending::<Result<(), _>>()).await;
                (result.map_err(|status| status.code()), began.elapsed())
            },
        );
        assert_eq!(open.unwrap(), "answer");
        let code = head.unwrap_err().code();
        assert_eq!(waiting, (Err(code), DIAL));
    }

    // The failure answers for a call that comes a little later. Then the next line may try.
    #[tokio::test(start_paused = true)]
    async fn a_failure_is_remembered_no_longer_than_it_took() {
        // The clock's own steps are a millisecond long.
        const STEPS: Duration = Duration::from_millis(5);
        let short = Duration::from_millis(300);
        for (dial, remembered) in [(short, short), (short * 10, REMEMBERED)] {
            let line = Line::default();
            let head = Departure::default();
            let failed = line.run(&head, async {
                pass(dial).await;
                Err::<(), _>(no_connection())
            });
            assert!(failed.await.is_err());
            pass(remembered - STEPS).await;
            assert!(!line.is_over(), "{dial:?}");
            let next = Departure::default();
            assert!(line.run(&next, pending::<Result<(), _>>()).await.is_err());
            pass(STEPS * 2).await;
            assert!(line.is_over(), "{dial:?}");
        }
    }

    // It may accept the next connection already.
    #[tokio::test(start_paused = true)]
    async fn an_address_that_refuses_at_once_is_asked_again_at_once() {
        let line = Line::default();
        let refused = ready(Err::<(), _>(no_connection()));
        assert!(line.run(&Departure::default(), refused).await.is_err());
        assert!(line.is_over());
    }

    // What the other node says concerns one call only.
    #[tokio::test]
    async fn an_answer_ends_no_other_call() {
        let line = Line::default();
        let refused = Err::<(), _>(Status::unavailable("from the other node"));
        let answer = line.run(&Departure::default(), ready(refused)).await;
        assert!(answer.is_err());
        let next = line.run(&Departure::default(), ready(Ok("answer"))).await;
        assert_eq!(next.unwrap(), "answer");
    }
}
