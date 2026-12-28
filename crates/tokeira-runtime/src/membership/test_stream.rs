//! A placement controller that a test plays: the client's real loop runs over
//! channels instead of a connection, so a test needs no socket and can pause
//! the clock.

use std::{sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use buffa::{EnumValue, Message, view::MessageView};
use connectrpc::{ConnectError, ErrorCode};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, RuntimeHeartbeat, RuntimeMembershipRequest, controller_directive,
    runtime_membership_request::Request,
};
use tokeira_types::data_version::{DATA_VERSION, DataVersion};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{
    ControllerRelease, MembershipClient, MembershipEnd,
    stream::{Connect, Connection, Directive, Directives, MembershipStream, Requests},
};

/// Requests that a stream takes before its controller reads one, few enough for
/// a controller that reads none to block the client's sends.
const REQUESTS_QUEUED: usize = 2;

/// What the client asks of its controller, in the order in which it asks.
pub(crate) enum Call {
    /// Which data the controller can read.
    Question(Question),
    /// A membership stream.
    Stream(TestStream),
}

#[derive(Clone)]
struct TestConnector {
    calls: mpsc::UnboundedSender<Call>,
    /// Whether the test answers the questions. If not, each is answered at once
    /// as a controller of the node's own release does.
    plays_answers: bool,
}

struct TestRequests(mpsc::Sender<RuntimeMembershipRequest>);
struct TestDirectives(mpsc::UnboundedReceiver<Result<pb::ControllerDirective>>);

impl Connect for TestConnector {
    fn connection(&self) -> Result<Box<dyn Connection>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl Connection for TestConnector {
    async fn describe(&self) -> Result<DataVersion, ConnectError> {
        if !self.plays_answers {
            return Ok(DATA_VERSION);
        }
        let gone = || ConnectError::new(ErrorCode::Unavailable, "the controller is gone");
        let (answer, answered) = oneshot::channel();
        self.calls
            .send(Call::Question(Question {
                answer,
                asked_at: Instant::now(),
            }))
            .map_err(|_| gone())?;
        answered.await.unwrap_or_else(|_| Err(gone()))
    }

    async fn open(&self) -> Result<MembershipStream> {
        let (requests_tx, requests) = mpsc::channel(REQUESTS_QUEUED);
        let (directives, directives_rx) = mpsc::unbounded_channel();
        self.calls
            .send(Call::Stream(TestStream {
                requests,
                directives,
                opened_at: Instant::now(),
            }))
            .map_err(|_| anyhow!("the test no longer plays a controller"))?;
        Ok(MembershipStream {
            requests: Box::new(TestRequests(requests_tx)),
            directives: Box::new(TestDirectives(directives_rx)),
        })
    }
}

#[async_trait]
impl Requests for TestRequests {
    async fn send(&mut self, request: RuntimeMembershipRequest) -> Result<()> {
        self.0
            .send(request)
            .await
            .map_err(|_| anyhow!("the controller is gone"))
    }
}

#[async_trait]
impl Directives for TestDirectives {
    async fn next(&mut self) -> Result<Option<Directive>> {
        let Some(directive) = self.0.recv().await.transpose()? else {
            return Ok(None);
        };
        // Through the wire format, as a directive reaches the client.
        let encoded = directive.encode_to_vec();
        let view = pb::ControllerDirectiveView::decode_view(&encoded)?;
        Ok(Some(Directive::read(&view)))
    }
}

/// A question that waits for its answer. Dropping it breaks its connection.
pub(crate) struct Question {
    answer: oneshot::Sender<Result<DataVersion, ConnectError>>,
    pub(crate) asked_at: Instant,
}

impl Question {
    pub(crate) fn answer(self, data_version: u32) {
        self.answer
            .send(Ok(DataVersion(data_version)))
            .expect("the client waits for the answer");
    }

    pub(crate) fn fail(self, code: ErrorCode) {
        self.answer
            .send(Err(ConnectError::new(code, "no answer")))
            .expect("the client waits for the answer");
    }
}

/// The controller's end of one membership stream. Dropping it ends the stream
/// without an error.
pub(crate) struct TestStream {
    requests: mpsc::Receiver<RuntimeMembershipRequest>,
    directives: mpsc::UnboundedSender<Result<pb::ControllerDirective>>,
    pub(crate) opened_at: Instant,
}

impl TestStream {
    /// The next request, or `None` once the client has left the stream.
    pub(crate) async fn request(&mut self) -> Option<Request> {
        self.requests
            .recv()
            .await
            .map(|request| request.request.expect("a request carries a message"))
    }

    /// The next heartbeat. The registration is read past.
    pub(crate) async fn heartbeat(&mut self) -> RuntimeHeartbeat {
        loop {
            match self.request().await.expect("the client left the stream") {
                Request::Heartbeat(heartbeat) => return *heartbeat,
                Request::Registration(_) => {}
            }
        }
    }

    /// The heartbeats that have been sent by now, those included that waited
    /// for the earlier ones to be read.
    #[cfg(feature = "test-support")]
    pub(crate) async fn arrived(&mut self) -> Vec<RuntimeHeartbeat> {
        let mut heartbeats = Vec::new();
        loop {
            settle().await;
            let Ok(request) = self.requests.try_recv() else {
                return heartbeats;
            };
            if let Some(Request::Heartbeat(heartbeat)) = request.request {
                heartbeats.push(*heartbeat);
            }
        }
    }

    /// Whether the client has left the stream.
    pub(crate) fn left(&self) -> bool {
        self.requests.is_closed()
    }

    /// Read heartbeats until they have carried `count` outcomes, and return
    /// those with the last heartbeat read.
    pub(crate) async fn outcomes(
        &mut self,
        count: usize,
    ) -> (Vec<(u32, pb::TakeResult, String)>, RuntimeHeartbeat) {
        let mut outcomes = Vec::new();
        loop {
            let heartbeat = self.heartbeat().await;
            outcomes.extend(outcomes_of(&heartbeat));
            if outcomes.len() >= count {
                return (outcomes, heartbeat);
            }
        }
    }

    /// Read heartbeats until one reports `state`.
    pub(crate) async fn drain_state(&mut self, state: pb::NodeDrainState) -> RuntimeHeartbeat {
        loop {
            let heartbeat = self.heartbeat().await;
            if heartbeat.drain_state == EnumValue::Known(state) {
                return heartbeat;
            }
        }
    }

    pub(crate) fn direct(&self, directive: pb::ControllerDirective) {
        self.directives
            .send(Ok(directive))
            .expect("the client left the stream");
    }

    /// Offer the first shards and take back the second, as a controller of the
    /// node's own release.
    pub(crate) fn place(&self, offer: &[u32], relinquish: &[u32]) {
        self.place_as(DATA_VERSION.0, offer, relinquish);
    }

    /// The same as a controller with this data version, or with none if it is 0.
    pub(crate) fn place_as(&self, data_version: u32, offer: &[u32], relinquish: &[u32]) {
        self.direct(pb::ControllerDirective {
            directive: Some(controller_directive::Directive::DesiredPlacement(
                pb::DesiredPlacementDirective {
                    acquire_bundles: offer.to_vec(),
                    relinquish_bundles: relinquish.to_vec(),
                    data_version,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        });
    }

    pub(crate) fn drain(&self) {
        self.direct(pb::ControllerDirective {
            directive: Some(controller_directive::Directive::Drain(
                pb::DrainDirective::default().into(),
            )),
            ..Default::default()
        });
    }

    /// End the stream with an error.
    pub(crate) fn fail(self) {
        let _ = self.directives.send(Err(anyhow!("the stream broke")));
    }
}

/// The outcomes that a heartbeat carries.
pub(crate) fn outcomes_of(heartbeat: &RuntimeHeartbeat) -> Vec<(u32, pb::TakeResult, String)> {
    heartbeat
        .take_outcomes
        .iter()
        .map(|outcome| {
            let EnumValue::Known(result) = outcome.result else {
                panic!("an unknown take result");
            };
            (outcome.bundle_id, result, outcome.error.clone())
        })
        .collect()
}

/// A running client and the controller it speaks to.
pub(crate) struct TestController {
    calls: mpsc::UnboundedReceiver<Call>,
    /// What the node knows of its controllers' release.
    pub(crate) release: watch::Receiver<ControllerRelease>,
    /// Tells the node to stop, as SIGTERM does.
    pub(crate) stop: CancellationToken,
    /// The hard way out.
    pub(crate) shutdown: CancellationToken,
    pub(crate) run: JoinHandle<MembershipEnd>,
}

impl TestController {
    /// Run `client` against a controller that the test plays. It is of the node's
    /// own release and says so without the test.
    pub(crate) fn start(client: MembershipClient) -> Self {
        Self::play(client, false)
    }

    /// Run `client` against controllers whose every answer the test plays.
    pub(crate) fn start_asked(client: MembershipClient) -> Self {
        Self::play(client, true)
    }

    fn play(client: MembershipClient, plays_answers: bool) -> Self {
        let (calls_tx, calls) = mpsc::unbounded_channel();
        let release = client.controller_release.subscribe();
        let stop = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let client = client
            .with_connector(Arc::new(TestConnector {
                calls: calls_tx,
                plays_answers,
            }))
            .with_stop_signal(stop.clone());
        let run = tokio::spawn(client.run(shutdown.clone()));
        Self {
            calls,
            release,
            stop,
            shutdown,
            run,
        }
    }

    /// The next question. The client must not open a stream before it.
    pub(crate) async fn question(&mut self) -> Question {
        match self.calls.recv().await.expect("the client is running") {
            Call::Question(question) => question,
            Call::Stream(_) => panic!("the client opened a stream without a question"),
        }
    }

    /// The next stream that the client opens. It must not ask before it.
    pub(crate) async fn stream(&mut self) -> TestStream {
        self.next_stream().await.expect("the client is running")
    }

    /// The next stream that the client opens, or `None` once it has returned.
    pub(crate) async fn next_stream(&mut self) -> Option<TestStream> {
        match self.calls.recv().await? {
            Call::Stream(stream) => Some(stream),
            Call::Question(_) => panic!("the client asked instead of opening a stream"),
        }
    }
}

/// Let `wait` pass on the paused clock, and everything happen that can.
///
/// The paused clock moves only once every task waits for something, so when
/// this returns there is nothing left that could have happened by then.
pub(crate) async fn pass(wait: Duration) {
    let waited = tokio::time::timeout(wait, std::future::pending::<()>()).await;
    assert!(
        waited.is_err(),
        "nothing ends an endless wait but its limit"
    );
}

/// Let everything happen that can happen without time passing.
pub(crate) async fn settle() {
    pass(Duration::from_millis(1)).await;
}
