//! The placement controller as the client's loop sees it: a connection that
//! answers one question, and a stream with a half that sends requests and a half
//! that yields directives.
//!
//! The loop must go on reading directives while a request waits to be sent, so
//! the two halves are separate values. All of it sits behind private traits so
//! that a test can run the real loop over channels, without a socket and under a
//! paused clock; [`Dialer`] is what production uses.

use std::time::Duration;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use connectrpc::{
    ConnectError,
    client::{
        BidiRecvHalf, BidiSendHalf, ClientConfig, ClientTransport, Http2Connection,
        Http2ConnectionBuilder,
    },
};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    __buffa::view::oneof::controller_directive::Directive as DirectiveView,
    ControllerDirectiveView, DescribeControllerRequest, PlacementControllerClient,
    RuntimeMembershipRequest,
};
use tokeira_types::{ShardId, data_version::DataVersion};

use super::ControllerConnection;

/// How long a membership or routing connection may be silent before the node pings it.
///
/// A controller whose host stops, or that a partition cuts off, closes nothing.
/// The node's heartbeats go on being accepted by its own socket for as long as
/// the operating system retries, which is many minutes, and all that time the
/// node is offered no shard. A ping is answered by the controller's connection
/// task, not by its placement loop, so a busy controller still answers it. It is
/// as frequent as the controller's own ping of its nodes.
pub const PING_INTERVAL: Duration = Duration::from_secs(5);

/// How long a ping may go unanswered before the node drops the connection and
/// dials again. With [`PING_INTERVAL`] a dead controller is noticed within
/// 15 seconds, half the length of a shard's lease, so the node reaches another
/// controller before a shard lost elsewhere is due to be placed.
pub const PING_TIMEOUT: Duration = Duration::from_secs(10);

/// How many requests may queue for the connection. It carries two, the question
/// and the stream, and the second begins after the first has ended.
const REQUESTS_QUEUED: usize = 1;

/// Membership and routing must abandon a silent peer within the same
/// half-lease. A stale subscription could otherwise outlive a successful
/// registration with the next controller.
pub fn controller_connection_builder() -> Http2ConnectionBuilder {
    Http2Connection::builder()
        .keep_alive_interval(PING_INTERVAL)
        .keep_alive_timeout(PING_TIMEOUT)
}

/// The sending half of a membership stream.
#[async_trait]
pub(super) trait Requests: Send {
    /// Hand one request to the connection. Success means that it is queued, not
    /// that the controller has it.
    async fn send(&mut self, request: RuntimeMembershipRequest) -> Result<()>;
}

/// The receiving half of a membership stream.
#[async_trait]
pub(super) trait Directives: Send {
    /// The next directive, or `None` once the controller has ended the stream
    /// without an error. Dropping the future loses no directive.
    async fn next(&mut self) -> Result<Option<Directive>>;
}

/// An open membership stream.
pub(super) struct MembershipStream {
    pub(super) requests: Box<dyn Requests>,
    pub(super) directives: Box<dyn Directives>,
}

/// Reaches the placement controller, one connection after another.
pub(super) trait Connect: Send + Sync {
    /// A new connection, for one question and one stream. Nothing is dialed
    /// before the question, so that is what fails when no controller answers.
    fn connection(&self) -> Result<Box<dyn Connection>>;
}

/// A connection to a placement controller.
///
/// The question and the stream share one so that the controller that answers is
/// also the one that places shards. What stands between can still send the two
/// to different controllers.
#[async_trait]
pub(super) trait Connection: Send + Sync {
    /// Ask which data the controller's release can read. A controller of 0.9.x
    /// doesn't know the question and answers with the code `Unimplemented`. It
    /// has no deadline of its own.
    async fn describe(&self) -> Result<DataVersion, ConnectError>;

    /// Open the membership stream. It may still turn out to lead nowhere: the
    /// first send or the first directive then fails.
    async fn open(&self) -> Result<MembershipStream>;
}

/// What a controller asks of this node, copied out of the message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Directive {
    /// Take the first shards and give up the second.
    Place {
        /// The sending controller's; 0 for one that doesn't say.
        data_version: DataVersion,
        /// Offered shards, in the message's order.
        offer: Vec<ShardId>,
        /// Shards to give up, in the message's order.
        relinquish: Vec<ShardId>,
    },
    /// Give up every shard and take no more.
    Drain,
    /// A connection budget, which changes nothing.
    ConnectionBudget,
    /// A message that asks nothing of the membership client.
    Nothing,
}

impl Directive {
    pub(super) fn read(message: &ControllerDirectiveView<'_>) -> Self {
        match &message.directive {
            Some(DirectiveView::DesiredPlacement(desired)) => Self::Place {
                data_version: DataVersion(desired.data_version),
                offer: desired
                    .acquire_bundles
                    .iter()
                    .copied()
                    .map(ShardId)
                    .collect(),
                relinquish: desired
                    .relinquish_bundles
                    .iter()
                    .copied()
                    .map(ShardId)
                    .collect(),
            },
            Some(DirectiveView::Drain(_)) => Self::Drain,
            Some(DirectiveView::ConnectionBudget(_)) => Self::ConnectionBudget,
            Some(DirectiveView::RoutingUpdate(_)) | None => Self::Nothing,
        }
    }
}

/// Dials the placement controller afresh for each question and its stream, or
/// carries them over the connection that a harness handed in.
pub(super) struct Dialer {
    pub(super) endpoint: String,
    pub(super) connection: Option<ControllerConnection>,
}

impl Connect for Dialer {
    fn connection(&self) -> Result<Box<dyn Connection>> {
        let config = ClientConfig::new(
            self.endpoint
                .parse()
                .map_err(|e| anyhow!("invalid controller endpoint: {e}"))?,
        );
        let connection = match &self.connection {
            Some(connection) => connection.clone(),
            // Over HTTP/2, because only that has a ping.
            None => controller_connection_builder()
                .lazy_plaintext(
                    self.endpoint
                        .parse()
                        .map_err(|e| anyhow!("invalid controller endpoint: {e}"))?,
                )
                .shared(REQUESTS_QUEUED),
        };
        Ok(Box::new(PlacementControllerClient::new(connection, config)))
    }
}

#[async_trait]
impl Connection for PlacementControllerClient<ControllerConnection> {
    async fn describe(&self) -> Result<DataVersion, ConnectError> {
        let answer = self
            .describe_controller(DescribeControllerRequest::default())
            .await?;
        Ok(DataVersion(answer.into_owned().data_version))
    }

    async fn open(&self) -> Result<MembershipStream> {
        let (requests, directives) = self
            .runtime_membership()
            .await
            .map_err(|e| anyhow!("runtime_membership stream failed: {e}"))?
            .into_split();
        Ok(MembershipStream {
            requests: Box::new(requests),
            directives: Box::new(directives),
        })
    }
}

#[async_trait]
impl Requests for BidiSendHalf<RuntimeMembershipRequest> {
    async fn send(&mut self, request: RuntimeMembershipRequest) -> Result<()> {
        BidiSendHalf::send(self, request)
            .await
            .map_err(|e| anyhow!("sending to the controller failed: {e}"))
    }
}

#[async_trait]
impl Directives
    for BidiRecvHalf<
        <ControllerConnection as ClientTransport>::ResponseBody,
        ControllerDirectiveView<'static>,
    >
{
    async fn next(&mut self) -> Result<Option<Directive>> {
        let message = self.message().await.map_err(|e| anyhow!("{e}"))?;
        Ok(message.map(|message| Directive::read(message.view())))
    }
}
