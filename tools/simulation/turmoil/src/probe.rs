//! Asks, from outside, whether every shard is served.
//!
//! A shard is served when a client can start a workflow on it. The store alone
//! can't show that: a node can hold a lease and refuse every call, because its
//! routes still name another owner or because it hasn't finished taking the
//! shard. So the probe starts workflows, through the public API.
//!
//! No node forwards a call for a shard that it doesn't own, so a client behind
//! a load balancer has to try again, and may find the owner on its next try or
//! its last. The probe leaves no luck in that: it offers each start to every
//! node in turn. A round in which nobody accepts one is a shard that nobody
//! serves. There is one probe for each node to begin at, on a host of its own,
//! because an owner that serves only calls that another node has refused before
//! would otherwise look healthy.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context as _;
use tokeira_proto::{
    common::WorkflowType,
    taskqueue::TaskQueue,
    workflowservice::{
        StartWorkflowExecutionRequest, workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, ShardId, execution_home_bundle};
use tonic::transport::{Channel, Endpoint};

use crate::{
    IDENTITY, NAMESPACE, PORT, Round, Trace, elapsed, observe, topology::Run, turmoil_channel,
};

/// The step recorded once every probe has found every shard served, for a fault
/// schedule to trigger on.
pub const ALL_SERVED: &str = "every shard is served, whichever node is asked first";

/// How long a node may take over one offer. A healthy node answers within a few
/// message latencies; one that has crashed never does.
const ANSWER_WITHIN: Duration = Duration::from_secs(2);
/// Between two rounds for a shard that is served.
const BETWEEN_ROUNDS: Duration = Duration::from_secs(1);
/// Before a refused start is offered again. The end of a silence is known to
/// this much and a round.
const AFTER_REFUSAL: Duration = Duration::from_millis(250);
/// How long the probes wait for the planned faults to hit, from the start of
/// the run. A run in which they don't fails in [`Run::drive`].
const PATIENCE: Duration = Duration::from_secs(200);

/// What the probes ask, and when they stop.
#[derive(Clone, Copy, Debug)]
pub struct Watch {
    /// The nodes to offer starts to. There is one probe for each.
    pub nodes: &'static [&'static str],
    /// How many shards the cluster has.
    pub shards: u32,
    /// How many planned store faults must have hit before the probes stop. If
    /// they never do, the probes stop after a few minutes, and the run fails.
    pub hits: usize,
    /// How long the probes go on after the last of those hits.
    pub lasting: Duration,
}

/// Add the probes to `run`. It ends when they stop.
pub fn every_shard(run: &mut Run, watch: Watch) {
    let served = Arc::default();
    for (index, &first) in watch.nodes.iter().enumerate() {
        let served = Arc::clone(&served);
        run.client(&format!("probe-{index}"), move |trace| async move {
            Probe::new(watch, index, first, trace, served)?.run().await
        });
    }
}

/// One probe, which begins each round at the node `first`.
#[derive(Clone)]
struct Probe {
    watch: Watch,
    first: &'static str,
    /// The nodes in the order in which this probe asks them.
    nodes: Vec<(&'static str, WorkflowServiceClient<Channel>)>,
    trace: Arc<Mutex<Trace>>,
    /// Which shards have been served to which probe.
    served: Arc<Mutex<BTreeSet<(&'static str, ShardId)>>>,
}

impl Probe {
    fn new(
        watch: Watch,
        index: usize,
        first: &'static str,
        trace: Arc<Mutex<Trace>>,
        served: Arc<Mutex<BTreeSet<(&'static str, ShardId)>>>,
    ) -> anyhow::Result<Self> {
        let nodes = watch
            .nodes
            .iter()
            .cycle()
            .skip(index)
            .take(watch.nodes.len())
            .map(|host| {
                // A crashed node leaves its connection open without a word. Only
                // the ping finds out, and a node that starts again there would
                // otherwise never be asked.
                let endpoint = Endpoint::from_shared(format!("http://{host}:{PORT}"))?
                    .http2_keep_alive_interval(ANSWER_WITHIN)
                    .keep_alive_timeout(ANSWER_WITHIN)
                    .keep_alive_while_idle(true);
                Ok((*host, WorkflowServiceClient::new(turmoil_channel(endpoint))))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Self {
            watch,
            first,
            nodes,
            trace,
            served,
        })
    }

    /// Ask about all shards at once, so that a slow answer for one delays none
    /// of the others.
    async fn run(self) -> anyhow::Result<()> {
        let shards: Vec<_> = (0..self.watch.shards)
            .map(|shard| tokio::task::spawn_local(self.clone().watch_shard(ShardId(shard))))
            .collect();
        for shard in shards {
            shard.await.context("a probe's task failed")?;
        }
        Ok(())
    }

    async fn watch_shard(self, shard: ShardId) {
        let mut workflow_ids = (0_u64..)
            .map(|index| format!("probe-{}-{index}", self.first))
            .filter(|id| {
                execution_home_bundle(
                    DEFAULT_NAMESPACE_ID.0.as_bytes(),
                    id.as_bytes(),
                    self.watch.shards,
                ) == shard
            });
        // Nothing is known before the first round, so it is always traced.
        let mut was_served = None;
        while !self.is_over() {
            let id = workflow_ids.next().expect("there is always another id");
            let began = elapsed();
            let answer = self.offer(&id).await;
            let ended = elapsed();
            let by = answer.as_ref().ok().copied();
            self.lock_trace().rounds.push(Round {
                first: self.first,
                shard,
                began,
                ended,
                by,
            });
            if was_served != Some(by.is_some()) {
                was_served = Some(by.is_some());
                let asked = format!("shard {}, asked from {} on,", shard.0, self.first);
                observe(
                    &self.trace,
                    match answer {
                        Ok(by) => format!("{asked} is served by {by}"),
                        Err(refusals) => format!("{asked} is served by nobody: {refusals}"),
                    },
                );
            }
            if by.is_some() {
                self.note_served(shard);
                tokio::time::sleep(BETWEEN_ROUNDS).await;
            } else {
                tokio::time::sleep(AFTER_REFUSAL).await;
            }
        }
    }

    /// Offer one start to each node in turn. Returns the node that accepted it,
    /// or what each of them said.
    async fn offer(&self, workflow_id: &str) -> Result<&'static str, String> {
        let request = StartWorkflowExecutionRequest {
            namespace: NAMESPACE.to_owned(),
            workflow_id: workflow_id.to_owned(),
            workflow_type: Some(WorkflowType {
                name: "probe".to_owned(),
            }),
            task_queue: Some(TaskQueue {
                name: "probe-queue".to_owned(),
                ..Default::default()
            }),
            request_id: format!("{workflow_id}-start"),
            identity: IDENTITY.to_owned(),
            ..Default::default()
        };
        let mut refusals = Vec::new();
        for (host, client) in &self.nodes {
            let mut client = client.clone();
            let answer = tokio::time::timeout(
                ANSWER_WITHIN,
                client.start_workflow_execution(request.clone()),
            )
            .await;
            refusals.push(match answer {
                Ok(Ok(_)) => return Ok(host),
                Ok(Err(status)) => format!("{host}: {:?}: {}", status.code(), status.message()),
                Err(_) => format!("{host}: no answer within {ANSWER_WITHIN:?}"),
            });
        }
        Err(refusals.join("; "))
    }

    /// Record [`ALL_SERVED`] when this was the last shard that a probe hadn't
    /// found served yet.
    fn note_served(&self, shard: ShardId) {
        let mut served = self.served.lock().expect("no probe panics with this lock");
        let all = self.watch.nodes.len() * self.watch.shards as usize;
        if served.insert((self.first, shard)) && served.len() == all {
            observe(&self.trace, ALL_SERVED);
        }
    }

    fn is_over(&self) -> bool {
        let end = self
            .lock_trace()
            .store_faults
            .iter()
            .filter(|fault| !fault.news.given_up)
            .nth(self.watch.hits - 1)
            .map_or(PATIENCE, |last| last.at + self.watch.lasting);
        elapsed() >= end
    }

    fn lock_trace(&self) -> std::sync::MutexGuard<'_, Trace> {
        self.trace.lock().expect("trace lock is never poisoned")
    }
}
