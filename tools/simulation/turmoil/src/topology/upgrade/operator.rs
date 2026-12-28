//! Whoever drains a node through the controllers, as an operator's tool does, and
//! stops it when a controller says that this is safe.

use std::{
    collections::HashSet,
    error::Error,
    sync::{Arc, Mutex},
    time::Duration,
};

use connectrpc::client::{ClientConfig, SharedHttp2Connection};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    DescribeNodeDrainRequest, MarkDrainingRequest, NodeDrainState, PlacementControllerClient,
};
use tokeira_types::IncarnationId;
use turmoil::net::TcpStream;

use super::{CONTROLLERS, KEEP_ALIVE};
use crate::{
    Trace, elapsed,
    faults::Hosts,
    observe,
    topology::{CONTROLLER_PORT, controller_endpoint},
    turmoil_connection, turmoil_connector_to,
};

/// How often the operator asks how far a node has got.
const ASK_EVERY: Duration = Duration::from_secs(1);
/// How long the operator waits for one answer.
const ANSWER_WITHIN: Duration = Duration::from_secs(2);

type Client = PlacementControllerClient<SharedHttp2Connection>;

#[derive(Clone, Debug)]
pub(super) struct Operator {
    pub(super) hosts: Hosts,
    pub(super) trace: Arc<Mutex<Trace>>,
}

impl Operator {
    /// Drain whichever node the fleet names, for as long as the run lasts.
    pub(super) async fn run(self) -> Result<(), Box<dyn Error>> {
        let controllers = CONTROLLERS.map(client);
        let mut told = HashSet::new();
        loop {
            for (host, node) in self.hosts.fleet.drains() {
                for controller in &controllers {
                    // A node is known to the controller that has its stream, so
                    // the operator asks both, and again until it drains: the
                    // node may change over between the two.
                    let state = describe(controller, node).await;
                    if state == Some(NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE) {
                        observe(&self.trace, format!("{host} has drained and is stopped"));
                        self.hosts.stop(host, elapsed());
                        break;
                    }
                    if state != Some(NodeDrainState::NODE_DRAIN_STATE_DRAINING)
                        && mark(controller, node).await
                        && told.insert(node)
                    {
                        observe(&self.trace, format!("{host} is told to drain"));
                    }
                }
            }
            tokio::time::sleep(ASK_EVERY).await;
        }
    }
}

fn client(host: &'static str) -> Client {
    let endpoint: http::Uri = controller_endpoint()
        .parse()
        .expect("the controller endpoint is a valid URI");
    let connection = turmoil_connection()
        .keep_alive_interval(KEEP_ALIVE.0)
        .keep_alive_timeout(KEEP_ALIVE.1)
        .lazy_with_connector(
            turmoil_connector_to(move |_| TcpStream::connect(format!("{host}:{CONTROLLER_PORT}"))),
            endpoint.clone(),
        )
        .shared(16);
    PlacementControllerClient::new(connection, ClientConfig::new(endpoint))
}

async fn describe(controller: &Client, node: IncarnationId) -> Option<NodeDrainState> {
    let request = DescribeNodeDrainRequest {
        node_id: node.to_string(),
        ..Default::default()
    };
    let answer = tokio::time::timeout(ANSWER_WITHIN, controller.describe_node_drain(request));
    let answer = answer.await.ok()?.ok()?;
    let answer = answer.view();
    answer.known.then(|| answer.state.as_known()).flatten()
}

async fn mark(controller: &Client, node: IncarnationId) -> bool {
    let request = MarkDrainingRequest {
        node_id: node.to_string(),
        ..Default::default()
    };
    let answer = tokio::time::timeout(ANSWER_WITHIN, controller.mark_node_draining(request)).await;
    matches!(answer, Ok(Ok(answer)) if answer.view().accepted)
}
