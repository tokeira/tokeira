//! Clients that go on starting workflows while their shards move.
//!
//! A client looks its workflow's shard up in the routing table of one node and
//! calls the node that the table names. Each shard has two clients: one goes by
//! the table of an old node, the other by the table of a new one. Neither
//! release forwards a start, so a client that asks any other node is refused.
//!
//! A new node gets the call over gRPC, and its status is the real one. An old
//! node here is a stand-in, so a stand-in for its handler commits the start: a
//! real one, under the fence of the node's lease, as 0.9.1 commits its own.
//! **Every refusal by an old node is UNAVAILABLE here**, because the stand-in
//! says so. What else 0.9.1 might answer can't be seen in these tests.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use tokeira_clock::Clock;
use tokeira_proto::{
    public::temporal::api::{common::v1::WorkflowType, taskqueue::v1::TaskQueue},
    workflowservice::{
        StartWorkflowExecutionRequest, workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_storage::{ExecutionHomeFence, InMemoryStore, WriteFence};
use tokeira_types::{IncarnationId, ShardId};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status, transport::Channel};
use uuid::Uuid;

use super::{
    fleet::{Fleet, Table, commit_start, elapse, every_shard, fact, start_request, workflow_ids},
    placement_cluster::Node,
};

/// How often a caller starts a workflow.
const EVERY: Duration = Duration::from_millis(100);
/// How long it waits after UNAVAILABLE. The SDKs' first retry comes after 100
/// milliseconds; this one is sooner, so that it finds more of the short gaps.
const RETRY_AFTER: Duration = Duration::from_millis(20);

/// Two callers of each shard.
pub(super) struct Callers {
    stop: CancellationToken,
    by_old: JoinSet<Calls>,
    by_new: JoinSet<Calls>,
    /// How many workflows there were before.
    before: usize,
}

impl Callers {
    /// Let them start workflows, whose ids begin with `name`, from now on. The
    /// observer must follow the routes already.
    pub(super) async fn start(fleet: &Fleet, name: &str) -> Self {
        let before = fleet.started_runs().await;
        let stop = CancellationToken::new();
        let (old, new) = fleet.tables();
        let [by_old, by_new] = [("old", old), ("new", new)].map(|(whose, tables)| {
            let mut callers = JoinSet::new();
            for shard in every_shard() {
                let table = tables[shard.0 as usize % tables.len()].clone();
                let prefix = format!("{name}-by-{whose}");
                callers.spawn(Caller::new(fleet, shard, table).run(prefix, stop.clone()));
            }
            callers
        });
        Self {
            stop,
            by_old,
            by_new,
            before,
        }
    }

    /// Stop them. Gives what those met that went by an old node's table, and
    /// what those met that went by a new node's.
    ///
    /// # Panics
    ///
    /// If any got an answer but success and UNAVAILABLE, or if not every start
    /// that succeeded, and no other, took effect once.
    pub(super) async fn stop(self, fleet: &Fleet, scenario: &str) -> [Calls; 2] {
        self.stop.cancel();
        let mut sums = [Calls::default(), Calls::default()];
        for (sum, mut callers) in sums.iter_mut().zip([self.by_old, self.by_new]) {
            while let Some(calls) = callers.join_next().await {
                sum.add(calls.expect("every answer is success or UNAVAILABLE"));
            }
        }
        let started = sums.iter().map(|calls| calls.started).sum::<usize>();
        assert_eq!(fleet.started_runs().await - self.before, started);
        for (whose, calls) in ["an old", "a new"].into_iter().zip(&sums) {
            fact(&format!(
                "the callers by the table of {whose} node, {scenario}: {calls:?}"
            ));
        }
        sums
    }
}

/// What came of the calls of one caller, or of several.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Calls {
    /// Workflows that were started.
    pub(super) started: usize,
    /// Answers of UNAVAILABLE on the way there, and tables that named nobody.
    pub(super) refused: usize,
    /// How many of them came from a node of this release, over gRPC.
    pub(super) refused_by_new: usize,
    /// How many of them were tables that named nobody.
    pub(super) unrouted: usize,
    /// The longest time that a caller, and so a shard, went without a success:
    /// from the first try of a start to its success, or to the end.
    pub(super) longest: Duration,
    /// Callers whose last start had not succeeded by the end.
    pub(super) still_refused: usize,
}

impl Calls {
    fn add(&mut self, other: Self) {
        self.started += other.started;
        self.refused += other.refused;
        self.refused_by_new += other.refused_by_new;
        self.unrouted += other.unrouted;
        self.longest = self.longest.max(other.longest);
        self.still_refused += other.still_refused;
    }
}

struct Caller {
    shard: ShardId,
    table: Table,
    old: Vec<Node>,
    new: BTreeMap<Uuid, WorkflowServiceClient<Channel>>,
    store: InMemoryStore,
    clock: Arc<dyn Clock>,
}

impl Caller {
    fn new(fleet: &Fleet, shard: ShardId, table: Table) -> Self {
        let new = fleet.new.iter().map(|node| {
            let channel = fleet.channel(&node.endpoint());
            (node.id.0, WorkflowServiceClient::new(channel))
        });
        Self {
            shard,
            table,
            old: fleet.old.iter().map(|old| old.node.clone()).collect(),
            new: new.collect(),
            store: fleet.store.clone(),
            clock: Arc::clone(&fleet.clock),
        }
    }

    async fn start_on(&self, node: IncarnationId, workflow_id: &str) -> Result<(), Status> {
        let Some(new) = self.new.get(&node.0) else {
            return self.start_on_old(node, workflow_id).await;
        };
        let request = StartWorkflowExecutionRequest {
            namespace: "default".to_owned(),
            workflow_id: workflow_id.to_owned(),
            workflow_type: Some(WorkflowType {
                name: "workflow".to_owned(),
            }),
            task_queue: Some(TaskQueue {
                name: "queue".to_owned(),
                ..Default::default()
            }),
            request_id: workflow_id.to_owned(),
            ..Default::default()
        };
        new.clone().start_workflow_execution(request).await?;
        Ok(())
    }

    /// The node goes by the lease that it has itself, whatever epoch the
    /// caller's table names: a start doesn't say one.
    async fn start_on_old(&self, node: IncarnationId, workflow_id: &str) -> Result<(), Status> {
        let old = self.old.iter().find(|old| old.id == node);
        let epoch = old
            .and_then(|old| old.epoch_of(self.shard))
            .ok_or_else(|| {
                Status::unavailable(format!("{node} has no lease of {:?}", self.shard))
            })?;
        let start = start_request(self.clock.now(), workflow_id.to_owned(), workflow_id);
        let fence = WriteFence::Lease(ExecutionHomeFence {
            home: self.shard,
            owner: node.to_string(),
            epoch,
        });
        commit_start(&self.store, start, fence)
            .await
            .map_err(|lost| Status::unavailable(lost.to_string()))
    }

    /// Start one workflow after another until `stop`, each until it succeeds.
    ///
    /// # Panics
    ///
    /// On any answer but success and UNAVAILABLE.
    async fn run(self, prefix: String, stop: CancellationToken) -> Calls {
        let mut calls = Calls::default();
        let mut ticks = interval(EVERY);
        // No burst of starts after a long silence.
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        for id in workflow_ids(&prefix, self.shard) {
            ticks.tick().await;
            if stop.is_cancelled() {
                break;
            }
            let since = Instant::now();
            let started = self.start_until(&id, &stop, &mut calls).await;
            calls.started += usize::from(started);
            calls.still_refused += usize::from(!started);
            calls.longest = calls.longest.max(since.elapsed());
        }
        calls
    }

    /// Whether the start succeeded before `stop`.
    async fn start_until(&self, id: &str, stop: &CancellationToken, calls: &mut Calls) -> bool {
        loop {
            let routes = self.table.routes();
            if let Some(owner) = routes.lookup_bundle_owner(self.shard) {
                let Err(refused) = self.start_on(owner.node_id, id).await else {
                    return true;
                };
                assert_eq!(refused.code(), Code::Unavailable, "{id}: {refused}");
                calls.refused_by_new += usize::from(self.new.contains_key(&owner.node_id.0));
            } else {
                calls.unrouted += 1;
            }
            calls.refused += 1;
            if stop.is_cancelled() {
                return false;
            }
            elapse(RETRY_AFTER).await;
        }
    }
}
