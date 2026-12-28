#![cfg(feature = "dsql-integration")]
//! Exercise simultaneous startup on a new store, preparation under workflow
//! traffic from actual 0.9.1 processes, and a takeover from one of them.
#![allow(clippy::print_stdout)] // Live operators need the timings, metric samples and individual failures.

#[path = "support/excused.rs"]
mod excused;
#[path = "support/previous_release.rs"]
mod previous_release;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::{Future, pending, poll_fn},
    net::SocketAddr,
    task::Poll,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use connectrpc::client::{ClientConfig, HttpClient};
use excused::{Kind, Tally, lost_connection};
use previous_release::{
    Fleet, PARTITIONS, SETUP_LIMIT, SHARDS, Settings, Standalone, built_programs, install_previous,
    mask_log, require_empty,
};
use sqlx::PgConnection;
use tokeira_edge::routing_cache::{RoutingCache, refresh_bundle_from_controller};
use tokeira_proto::{
    common::{Payload, Payloads, WorkflowExecution, WorkflowType},
    connect::tokeira::internal::controller::v1::{NominateRequest, PlacementControllerClient},
    enums::{CommandType, QueryResultType, TaskQueueKind, WorkflowExecutionStatus},
    public::temporal::api::{
        command::v1::{Command, CompleteWorkflowExecutionCommandAttributes, command::Attributes},
        query::v1::WorkflowQuery,
    },
    taskqueue::{StickyExecutionAttributes, TaskQueue},
    workflow::WorkflowExecutionInfo,
    workflowservice::{
        DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse, GetClusterInfoRequest,
        GetSystemInfoRequest, GetSystemInfoResponse, PollWorkflowTaskQueueRequest,
        PollWorkflowTaskQueueResponse, QueryWorkflowRequest, RespondQueryTaskCompletedRequest,
        RespondWorkflowTaskCompletedRequest, StartWorkflowExecutionRequest,
        workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_storage::{
    dsql::{
        ConnectionControlLeaseRepository, ConnectionFactory, ControlLeaseAcquireOutcome,
        ControlLeaseAcquireRequest, ControlLeaseClusterIdentity, ControlLeaseError, EMBEDDED_OWNER,
        MINIMUM_SERVED_VERSION, MigrationRunner, OWNER_ADMISSION_MARGIN, OWNER_LEASE_DURATION,
        OwnershipClaim, Prepared, TOKEIRAD_IDENTITY, TOKEIRAD_OWNER,
    },
    lease::{FAR_EXPIRY, FREE_SINCE},
};
use tokeira_types::{
    DEFAULT_NAMESPACE_ID, PlacementConfig, QueuePartition, ShardId, bundle_for_partition,
    data_version::DATA_VERSION, execution_home_bundle, workflow_queue_partition,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinSet,
    time::{Instant, interval, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Status, transport::Channel};
use uuid::Uuid;

type Lease = (Option<String>, i64, Option<String>);
type Owners = BTreeMap<Uuid, Lease>;
type Client = WorkflowServiceClient<Channel>;
const SERVICE_LIMIT: Duration = Duration::from_secs(10);
const RESTART_LIMIT: Duration = Duration::from_secs(70);
const ATTEMPT_LIMIT: Duration = Duration::from_secs(5);
const CONNECT_LIMIT: Duration = Duration::from_secs(30);
/// The nodes answer no start while the schema changes, so this is also the
/// longest silence that an upgrade may cause.
const PREPARE_LIMIT: Duration = Duration::from_secs(30);

/// How long a start may take once the schema is prepared.
const START_LIMIT: Duration = Duration::from_secs(3);
/// The time from one start to the next on each node.
const START_PACE: Duration = Duration::from_millis(200);
/// The starts that each node takes before the preparation, and again after it.
const STEADY_STARTS: usize = 5;

// The runbook runs these tests with `cargo test`, which ends no test. A step
// that hangs has to end by itself, or its cluster stays up unwatched.
async fn connect(factory: &ConnectionFactory) -> Result<PgConnection> {
    Ok(timeout(CONNECT_LIMIT, factory.create_connection())
        .await
        .context("connecting to DSQL")??)
}

async fn prepare(runner: &MigrationRunner, db: &mut PgConnection) -> Result<Prepared> {
    Ok(timeout(PREPARE_LIMIT, runner.prepare(db))
        .await
        .context("preparing the schema")??)
}

fn retry_sql(code: Option<&str>) -> bool {
    code == Some("40001")
}

// Preparation can conflict even with a SELECT of shard_lease. Keep every
// retry inside the caller's deadline, including time spent waiting for SQL.
async fn retry_conflicts<T>(mut query: impl AsyncFnMut() -> sqlx::Result<T>) -> Result<T> {
    let mut tick = interval(Duration::from_millis(100));
    loop {
        tick.tick().await;
        match query().await {
            Err(sqlx::Error::Database(e)) if retry_sql(e.code().as_deref()) => continue,
            other => return Ok(other?),
        }
    }
}

async fn owners(connection: &mut PgConnection) -> Result<Owners> {
    let rows = timeout(
        SERVICE_LIMIT,
        retry_conflicts(async || {
            sqlx::query_as::<_, (Uuid, Option<String>, i64, Option<String>)>(
                "SELECT shard_id, owner, epoch, node_endpoint FROM shard_lease",
            )
            .fetch_all(&mut *connection)
            .await
        }),
    )
    .await
    .context("reading shard leases")??;
    Ok(rows
        .into_iter()
        .map(|(id, owner, epoch, endpoint)| (id, (owner, epoch, endpoint)))
        .collect())
}

fn owner_at(leases: &Owners, node: SocketAddr) -> Option<&str> {
    let address = node.to_string();
    leases.values().find_map(|(owner, _, endpoint)| {
        (endpoint.as_ref() == Some(&address))
            .then_some(owner.as_deref())
            .flatten()
    })
}

async fn settled(
    connection: &mut PgConnection,
    fleet: &Fleet,
    departed: Option<&str>,
    required: impl Fn(SocketAddr) -> bool,
) -> Result<Owners> {
    let mut clock = interval(Duration::from_secs(1));
    let mut previous = Owners::new();
    let result = timeout(Duration::from_secs(120), async {
        loop {
            clock.tick().await;
            let snapshot = owners(connection).await?;
            if snapshot.len() == SHARDS
                && snapshot == previous
                // The replacement listens on the same port, so the address
                // alone cannot distinguish it from its predecessor.
                && snapshot.values().all(|(owner, _, _)| owner.is_some() && owner.as_deref() != departed)
                && fleet.nodes.iter().all(|node| {
                    !required(node.grpc) || owner_at(&snapshot, node.grpc).is_some()
                })
            {
                println!("lease rows name owners for all {SHARDS} shards");
                return Ok(snapshot);
            }
            previous = snapshot;
        }
    })
    .await;
    if !matches!(result, Ok(Ok(_))) {
        for node in &fleet.nodes {
            let address = node.grpc.to_string();
            let count = previous
                .values()
                .filter(|(owner, _, endpoint)| {
                    owner.is_some() && endpoint.as_ref() == Some(&address)
                })
                .count();
            println!("{} owns {count} shards", node.grpc);
        }
        let owned = previous
            .values()
            .filter(|(owner, _, _)| owner.is_some())
            .count();
        println!(
            "{} shards without an owner ({} rows)",
            SHARDS.saturating_sub(owned),
            previous.len()
        );
    }
    result.context("waiting for stable lease rows naming owners")?
}

fn changes(before: &Owners, after: &Owners, released: &[Uuid]) -> usize {
    let mut unexpected = 0;
    for (shard, previous) in before {
        let current = after.get(shard);
        if current != Some(previous) {
            println!(
                "{}",
                mask_log(&format!(
                    "shard {shard} changed from {previous:?} to {current:?}"
                ))
            );
            if !released.contains(shard) {
                unexpected += 1;
            }
        }
    }
    unexpected
}

fn departed_shards(leases: &Owners, departed: &str) -> Vec<Uuid> {
    leases
        .iter()
        .filter_map(|(&key, (owner, _, _))| (owner.as_deref() == Some(departed)).then_some(key))
        .collect()
}

fn fallback_shards(leases: &Owners, protected: &[Uuid], nodes: usize) -> Result<Vec<Uuid>> {
    // The controller assigns unowned shards by number modulo the sorted
    // active nodes (crates/tokeira-controller/src/placement.rs:124-162
    // @ v0.9.1). One full cycle covers every position of the new ID.
    // Preserve both synthetic owners in the marked-lease test.
    let keys: Vec<_> = leases.keys().copied().collect();
    keys.windows(nodes)
        .find(|window| {
            window.iter().all(|key| !protected.contains(key))
                && window
                    .windows(2)
                    .all(|pair| pair[1].as_u128() == pair[0].as_u128() + 1)
        })
        .map(<[Uuid]>::to_vec)
        .context("no consecutive unmarked shards")
}

#[derive(Default)]
struct Restart {
    // Rebalancing before the baseline can leave stale routes but never
    // excuses a change to a baseline lease.
    startup: Option<(Instant, Vec<Uuid>)>,
    // Load and preparation run in the same try_join! task. Publish the
    // affected shards before killing the process so even an in-flight call
    // can distinguish a restart from an outage during preparation.
    node: Cell<Option<SocketAddr>>,
    /// When that node listened again.
    listened: Cell<Option<Instant>>,
    released: RefCell<Vec<Uuid>>,
}

fn startup_shards(leases: &Owners, nodes: &[SocketAddr]) -> Result<Vec<Uuid>> {
    if nodes.iter().all(|&node| owner_at(leases, node).is_some()) {
        return Ok(Vec::new());
    }
    // With just one active node the first placement can give it every
    // shard. Owned shards are skipped on every subsequent placement
    // (crates/tokeira-controller/src/placement.rs:129-160 @ v0.9.1).
    fallback_shards(leases, &[], nodes.len())
}

async fn previous_baseline(db: &mut PgConnection, fleet: &Fleet) -> Result<(Owners, Restart)> {
    let leases = settled(db, fleet, None, |_| false).await?;
    let nodes: Vec<_> = fleet.nodes.iter().map(|node| node.grpc).collect();
    let keys = startup_shards(&leases, &nodes)?;
    if keys.is_empty() {
        return Ok((leases, Restart::default()));
    }
    println!("releasing {keys:?} before taking the baseline");
    Restart::release(db, &leases, &keys).await?;
    let baseline = settled(db, fleet, None, |_| true).await?;
    // A node that has lost its routing stream keeps the old routes until it
    // connects again, and its wait for that grows to 30 seconds
    // (run_routing_subscription in crates/tokeira-edge/src/routing_cache.rs
    // @ v0.9.1). A call that begins in that time may need longer.
    let restart = Restart {
        startup: Some((Instant::now() + Duration::from_secs(30), keys)),
        ..Default::default()
    };
    Ok((baseline, restart))
}

/// Runs workflows until no call that begins after it has a longer limit for
/// the sake of the shards released at the start. Otherwise a node that falls
/// silent during the preparation would have 70 seconds to recover unnoticed.
async fn warm_up(restart: &Restart, mut workflow: impl AsyncFnMut() -> Result<()>) -> Result<()> {
    loop {
        workflow().await?;
        if restart
            .startup
            .as_ref()
            .is_none_or(|(until, _)| Instant::now() >= *until)
        {
            return Ok(());
        }
    }
}

impl Restart {
    async fn release(db: &mut PgConnection, leases: &Owners, keys: &[Uuid]) -> Result<()> {
        // A killed process cannot release its leases. The old controller
        // skips even an expired lease with an owner. Use the same fence as
        // RELEASE_LEASE (crates/tokeira-storage/src/dsql/run_repository/leases.rs:50-53
        // @ v0.9.1) so no successor can be evicted by a retry.
        timeout(Duration::from_secs(30), async {
            for key in keys {
                let (owner, epoch, _) = &leases[key];
                let released = retry_conflicts(async || {
                    sqlx::query_scalar::<_, i64>(
                        "UPDATE shard_lease
                        SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL
                        WHERE shard_id = $1 AND owner = $2 AND epoch = $3
                        RETURNING epoch",
                    )
                    .bind(key)
                    .bind(owner)
                    .bind(epoch)
                    .fetch_optional(&mut *db)
                    .await
                })
                .await?;
                ensure!(
                    released == Some(epoch + 1),
                    "owner or epoch changed before release of {key}"
                );
            }
            Ok(())
        })
        .await
        .context("releasing shard leases")?
    }

    async fn replace(
        &self,
        db: &mut PgConnection,
        fleet: &mut Fleet,
        before: &Owners,
        protected: &[Uuid],
    ) -> Result<Owners> {
        let node = fleet.nodes[2].grpc;
        let departed = owner_at(before, node).context("restarting node must own a shard")?;
        let keys = departed_shards(before, departed);
        self.node.set(Some(node));
        self.released.replace(keys.clone());
        fleet.nodes[2].restart().await?;
        self.listened.set(Some(Instant::now()));
        Self::release(db, before, &keys).await?;
        let mut after = settled(db, fleet, Some(departed), |addr| addr != node).await?;
        if let Some(extra) = self.fallback(before, &after, node, protected, fleet.nodes.len())? {
            self.released.borrow_mut().extend_from_slice(&extra);
            Self::release(db, &after, &extra).await?;
            after = settled(db, fleet, Some(departed), |_| true).await?;
            self.check(before, &after)?;
        }
        Ok(after)
    }

    fn fallback(
        &self,
        before: &Owners,
        after: &Owners,
        node: SocketAddr,
        protected: &[Uuid],
        nodes: usize,
    ) -> Result<Option<Vec<Uuid>>> {
        // Check every untouched lease before allowing any extra movement.
        self.check(before, after)?;
        if owner_at(after, node).is_some() {
            return Ok(None);
        }
        // A startup release doesn't justify moving a surviving owner's
        // shard again. Only the departed owner's leases must be given up.
        let mut protected = protected.to_vec();
        if let Some((_, keys)) = &self.startup {
            protected.extend_from_slice(keys);
        }
        Ok(Some(fallback_shards(after, &protected, nodes)?))
    }

    fn check(&self, before: &Owners, after: &Owners) -> Result<()> {
        ensure!(
            changes(before, after, &self.released.borrow()) == 0,
            "another node lost a shard"
        );
        Ok(())
    }
}

async fn metrics(fleet: &Fleet, stage: &str) -> Result<()> {
    for node in &fleet.nodes {
        let page = async {
            let mut socket = TcpStream::connect(node.metrics).await?;
            socket
                .write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await?;
            let mut response = String::new();
            socket.read_to_string(&mut response).await?;
            Ok::<_, std::io::Error>(response)
        };
        let response = timeout(ATTEMPT_LIMIT, page)
            .await
            .with_context(|| format!("reading the metrics of {} ({stage})", node.grpc))??;
        ensure!(
            response
                .lines()
                .next()
                .is_some_and(|line| line.contains(" 200 ")),
            "metrics unavailable on {}",
            node.metrics
        );
        let mut connections = None;
        let mut retries = 0.0;
        for line in response.lines() {
            if line.starts_with("tokeira_dsql_reservoir_live_connections") {
                connections = line.split_whitespace().nth(1);
            } else if line.starts_with("tokeira_storage_dsql_retry_total") {
                retries += line
                    .split_whitespace()
                    .nth(1)
                    .context("retry sample")?
                    .parse::<f64>()?;
            }
        }
        println!(
            "{stage} node {} transactions retried {retries}, open connections {}",
            node.grpc,
            connections.context("no live connection sample")?
        );
    }
    Ok(())
}

fn lease(leases: &Owners, shard: ShardId) -> Option<&Lease> {
    // DsqlRunRepository encodes the shard in the last four bytes, big endian.
    leases
        .iter()
        .find_map(|(key, row)| (key.as_u128() as u32 == shard.0).then_some(row))
}

fn endpoint(leases: &Owners, shard: ShardId) -> Option<SocketAddr> {
    let (owner, _, endpoint) = lease(leases, shard)?;
    owner.as_ref()?;
    endpoint.as_ref()?.parse().ok()
}

fn execution_shard(id: &str) -> ShardId {
    execution_home_bundle(
        DEFAULT_NAMESPACE_ID.0.as_bytes(),
        id.as_bytes(),
        SHARDS as u32,
    )
}

fn queue_shard(name: &str) -> ShardId {
    let partition = workflow_queue_partition(DEFAULT_NAMESPACE_ID, name, PARTITIONS);
    bundle_for_partition(partition, SHARDS as u32)
}

struct Work {
    id: String,
    queue: String,
    execution: ShardId,
    poll: ShardId,
}

fn choose_work(node: SocketAddr, leases: &Owners) -> Option<Work> {
    let local = |shard| endpoint(leases, shard) == Some(node);
    if !(0..SHARDS as u32).map(ShardId).any(local) {
        return None;
    }
    // EdgeRouter picks one workflow partition per queue. Only four of the
    // 32 shards can host polls, so a node with execution shards may have
    // no possible local queue. In that case poll the queue's own endpoint.
    let queue_homes = (0..PARTITIONS)
        .map(|p| bundle_for_partition(QueuePartition(p), SHARDS as u32))
        .filter(|&shard| endpoint(leases, shard).is_some())
        .collect::<Vec<_>>();
    if queue_homes.is_empty() {
        return None;
    }
    let local_queue = queue_homes.iter().copied().any(local);
    let random_names = || std::iter::repeat_with(|| Uuid::new_v4().to_string());
    let id = random_names().find(|id| local(execution_shard(id)))?;
    let queue = random_names().find(|name| {
        let shard = queue_shard(name);
        if local_queue {
            local(shard)
        } else {
            queue_homes.contains(&shard)
        }
    })?;
    Some(Work {
        execution: execution_shard(&id),
        poll: queue_shard(&queue),
        id,
        queue,
    })
}

#[derive(Clone, Copy)]
enum Target {
    Node(SocketAddr),
    Execution(ShardId),
    Poll(ShardId),
}

impl Restart {
    /// Whether the restart explains that an attempt which began at `begun`
    /// lost its connection to `node`. Each attempt has a connection of its
    /// own, so one that began after the node listened again was cut by a
    /// second end of the node, and that is a fault.
    fn cut(&self, node: SocketAddr, begun: Instant) -> bool {
        self.node.get() == Some(node) && self.listened.get().is_none_or(|at| begun < at)
    }

    fn limit(&self, start: Instant, target: Target) -> Duration {
        let affected = match target {
            Target::Node(node) => self.node.get() == Some(node),
            Target::Execution(shard) | Target::Poll(shard) => {
                let matches = |key: &Uuid| key.as_u128() as u32 == shard.0;
                self.released.borrow().iter().any(matches)
                    || self
                        .startup
                        .as_ref()
                        .is_some_and(|(until, keys)| start < *until && keys.iter().any(matches))
            }
        };
        if affected {
            RESTART_LIMIT
        } else {
            SERVICE_LIMIT
        }
    }

    fn task_deadline(&self, start: Instant, work: &Work) -> Instant {
        // An empty queue may be waiting for the execution owner to recover.
        // Empty polls and replacement tokens spend the same allowance.
        start
            + self
                .limit(start, Target::Poll(work.poll))
                .max(self.limit(start, Target::Execution(work.execution)))
    }

    fn deadline(&self, start: Instant, target: Target, task: Option<(Instant, &Work)>) -> Instant {
        // An unaffected owner must still answer promptly even when the
        // other end of the dispatch is recovering.
        let deadline = start + self.limit(start, target);
        match task {
            Some((started, work)) => deadline.min(self.task_deadline(started, work)),
            None => deadline,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    Retry,
    Repoll,
    /// Only the run itself can say whether the completion was taken.
    Look,
    Verify,
    Fail,
}

fn may_have_lost_reply(sent: bool, status: &Status) -> bool {
    // A connection failure before issuing the RPC cannot explain a
    // subsequent missing task. A timeout or a cut after sending can.
    sent && (matches!(status.code(), Code::DeadlineExceeded | Code::Unavailable)
        || lost_connection(status))
}

/// The excused kind of an answer by its text. Whether the node and the time
/// excuse it too is for [`TrafficStats::conflict`] to say.
fn conflict_kind(status: &Status) -> Option<Kind> {
    let internal = status.code() == Code::Internal;
    internal.then(|| Kind::of(status.message())).flatten()
}

fn on_error(status: &Status, completing: bool, lost_reply: bool) -> Step {
    match status.code() {
        // A schema conflict escapes as INTERNAL, on the lease read or after
        // the lane's last retry. The transaction hasn't written anything, so
        // even a completion can retry the same token
        // (crates/tokeira-storage/src/dsql/run_repository/commit.rs:55-76,
        // crates/tokeira-storage/src/dsql/run_repository/mod.rs:1564-1575,
        // crates/tokeira-runtime/src/lane.rs:2361-2382,
        // crates/tokeira-edge/src/grpc/errors.rs:153 @ v0.9.1).
        Code::Internal if conflict_kind(status).is_some() => Step::Retry,
        // The old token can never pass the new owner's epoch check
        // (crates/tokeira-runtime/src/runtime/mod.rs:1992-2001 and
        // crates/tokeira-edge/src/grpc/errors.rs:118-125 @ v0.9.1). That check
        // comes before any look at the run. So if an earlier attempt lost its
        // reply, the run can be complete, and a poll would wait in vain.
        Code::Aborted if completing && lost_reply => Step::Look,
        Code::Aborted if completing => Step::Repoll,
        // A replay can find a closed run or a missing task. Only Describe
        // can establish that the first attempt completed this exact run
        // (crates/tokeira-edge/src/errors.rs:578-604 @ v0.9.1).
        Code::NotFound if completing && lost_reply => Step::Verify,
        Code::Unavailable | Code::Aborted | Code::ResourceExhausted | Code::DeadlineExceeded => {
            Step::Retry
        }
        _ => Step::Fail,
    }
}

fn polled_token(
    response: PollWorkflowTaskQueueResponse,
    expected: &WorkflowExecution,
) -> Result<Option<Vec<u8>>> {
    if response.task_token.is_empty() {
        return Ok(None);
    }
    ensure!(
        response.workflow_execution.as_ref() == Some(expected),
        "poll returned another execution"
    );
    Ok(Some(response.task_token))
}

fn check_start(first: &str, repeated: &str) -> Result<()> {
    ensure!(
        !first.is_empty() && first == repeated,
        "repeated start changed run from {first:?} to {repeated:?}"
    );
    Ok(())
}

fn check_completed(
    expected: &WorkflowExecution,
    response: DescribeWorkflowExecutionResponse,
) -> Result<()> {
    let info = response
        .workflow_execution_info
        .context("description missing execution info")?;
    ensure!(
        info.execution.as_ref() == Some(expected),
        "description names another execution"
    );
    // service/history/workflow/mutable_state_impl.go:4860-4867 @ v1.32.0
    // distinguishes successful completion from every other closed state.
    ensure!(
        info.status == WorkflowExecutionStatus::Completed as i32,
        "run {} ended with status {:?}",
        expected.run_id,
        info.status()
    );
    Ok(())
}

/// Whether the run is over. One that is over has to be complete.
fn is_over(
    expected: &WorkflowExecution,
    response: DescribeWorkflowExecutionResponse,
) -> Result<bool> {
    let info = response.workflow_execution_info.as_ref();
    if info.is_some_and(|info| info.status == WorkflowExecutionStatus::Running as i32) {
        return Ok(false);
    }
    check_completed(expected, response)?;
    Ok(true)
}

const START: &str = "StartWorkflowExecution";
/// The queue of the runs that only show whether a node takes a start. Nobody
/// polls it.
const IDLE_QUEUE: &str = "idle";

fn start_request(id: &str, queue: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: id.into(),
        request_id: id.into(),
        task_queue: Some(TaskQueue {
            name: queue.into(),
            ..Default::default()
        }),
        workflow_type: Some(WorkflowType {
            name: "prepare".into(),
        }),
        ..Default::default()
    }
}

/// One attempt at `node` itself. Nothing moves a shard while the schema is
/// prepared, so there is no other node to try. The caller limits the time.
async fn start_on(node: SocketAddr, id: &str) -> Result<String, Status> {
    let mut client = Client::connect(format!("http://{node}"))
        .await
        .map_err(|error| Status::unavailable(format!("connect: {error:#}")))?;
    let reply = client
        .start_workflow_execution(start_request(id, IDLE_QUEUE))
        .await?;
    Ok(reply.into_inner().run_id)
}

/// A start that `node` took, over all attempts.
struct Start {
    node: SocketAddr,
    sent: Instant,
    answered: Instant,
    id: String,
    run_id: String,
}

/// What the nodes did with the starts of [`Starters`].
#[derive(Default)]
struct Starts {
    taken: Vec<Start>,
    /// The answers by a conflict with the changing schema.
    conflicts: Tally,
    /// Any other error, by node, with the text of the first one.
    refused: BTreeMap<SocketAddr, (usize, String)>,
}

impl Starts {
    fn of(&self, node: SocketAddr) -> impl Iterator<Item = &Start> {
        self.taken.iter().filter(move |start| start.node == node)
    }
}

/// Whether every node went on with its work. The schema began to change at
/// `changed`, and the preparation went on from `begun` to `ended`.
///
/// No answer is expected in that time. A change of the schema makes the open
/// transactions conflict, a node of 0.9.1 then runs a start again from the
/// beginning, and the changes follow each other too closely for one to pass.
/// But each start has to wait there and be taken soon after the end. One that
/// is refused, or waits longer, means that the node itself had stopped. A node
/// that serves says nothing of the others, so each is judged alone.
fn check_service(
    starts: &Starts,
    nodes: &[SocketAddr],
    [begun, changed, ended]: [Instant; 3],
) -> Result<()> {
    let took = ended - begun;
    println!(
        "the preparation took {took:?}, the schema changed in the last {:?} of it",
        ended - changed
    );
    let limit = took + START_LIMIT;
    let mut problems = Vec::new();
    for &node in nodes {
        let longest = |counts: &dyn Fn(&Start) -> bool| {
            let counted = starts.of(node).filter(|start| counts(start));
            counted.map(|start| start.answered - start.sent).max()
        };
        let before = longest(&|start| start.answered <= begun);
        let wait = longest(&|_| true).unwrap_or_default();
        let after = longest(&|start| start.sent >= ended);
        let within = starts
            .of(node)
            .filter(|start| start.sent >= changed && start.sent < ended)
            .count();
        println!(
            "{node} took {within} starts sent while the schema changed. Longest wait {wait:?}, of those before the preparation {before:?}, of those after it {after:?}. Answers to starts: {}",
            starts.conflicts.told(&node.to_string())
        );
        if let Some((count, first)) = starts.refused.get(&node) {
            problems.push(format!("{node} refused {count} starts, first with {first}"));
        }
        problems.extend(starts.conflicts.too_many(&node.to_string()));
        if within == 0 {
            problems.push(format!(
                "{node} took no start that was sent while the schema changed"
            ));
        }
        if wait > limit {
            problems.push(format!(
                "{node} left a start waiting for {wait:?}, more than {limit:?}"
            ));
        }
        if after.is_none_or(|after| after > START_LIMIT) {
            problems.push(format!(
                "{node} needed {after:?} for a start after the preparation, more than {START_LIMIT:?}"
            ));
        }
    }
    ensure!(problems.is_empty(), "{}", problems.join("; "));
    Ok(())
}

/// When the schema was prepared, as far as this test can see it.
#[derive(Clone, Copy, Default)]
struct Window {
    begun: Option<Instant>,
    /// The first change was seen. The nodes can have met it a moment before.
    changed: Option<Instant>,
    ended: Option<Instant>,
}

#[derive(Default)]
struct TrafficStats {
    /// The nodes of release 0.9.1. This release has to answer without the
    /// conflict, whatever else goes on.
    previous: Vec<SocketAddr>,
    window: Cell<Window>,
    /// The answers by a conflict with the schema, by the phase in which they
    /// came.
    phases: RefCell<BTreeMap<&'static str, usize>>,
    /// Those of them that are excused, of all calls and not only of starts.
    excused: RefCell<Tally>,
    /// The earliest one in the window that came before a change was seen.
    unexplained: Cell<Option<Instant>>,
}

impl TrafficStats {
    fn previous(nodes: &[SocketAddr]) -> Self {
        Self {
            previous: nodes.to_vec(),
            window: Cell::default(),
            phases: RefCell::default(),
            excused: RefCell::default(),
            unexplained: Cell::default(),
        }
    }

    fn set_window(&self, set: impl FnOnce(&mut Window)) {
        let mut window = self.window.get();
        set(&mut window);
        self.window.set(window);
    }

    /// Counts an INTERNAL answer by a conflict, and fails where the known
    /// fault of 0.9.1 can't be its reason: that release passes on a conflict
    /// with a change of the schema, so there has to be one.
    fn conflict(&self, node: SocketAddr, kind: Kind) -> Result<()> {
        let now = Instant::now();
        let Window {
            begun,
            changed,
            ended,
        } = self.window.get();
        let (phase, known) = match (begun, changed, ended) {
            (_, _, Some(end)) if now <= end + excused::TAIL => ("shortly after", true),
            (_, _, Some(_)) => ("later", false),
            (_, Some(_), None) => ("while the schema changed", true),
            (Some(_), None, None) => {
                // Only the next look can tell which came first.
                if self.unexplained.get().is_none() {
                    self.unexplained.set(Some(now));
                }
                ("before a change was seen", true)
            }
            (None, None, None) => ("before the preparation", false),
        };
        *self.phases.borrow_mut().entry(phase).or_default() += 1;
        let name = kind.name();
        ensure!(
            self.previous.contains(&node),
            "{node}, which isn't of 0.9.1, answered {name}"
        );
        ensure!(known, "{name} {phase}");
        self.excused.borrow_mut().count(&node.to_string(), kind);
        Ok(())
    }

    /// Takes note that a look, sent at `sent`, found the schema unchanged. A
    /// conflict from before it therefore had another reason.
    fn unchanged(&self, sent: Instant) -> Result<()> {
        ensure!(
            self.unexplained.get().is_none_or(|at| at >= sent),
            "INTERNAL by a conflict before the first change of the schema"
        );
        Ok(())
    }
}

impl Drop for TrafficStats {
    fn drop(&mut self) {
        println!(
            "INTERNAL answers by a conflict, by phase: {:?}",
            self.phases.borrow()
        );
        for node in &self.previous {
            let told = self.excused.borrow().told(&node.to_string());
            println!("{node} gave these excused answers to all calls: {told}");
        }
    }
}

/// Asks each node for starts of shards that it owns.
struct Starters<'a, F> {
    stats: &'a TrafficStats,
    leases: &'a Owners,
    nodes: [SocketAddr; 3],
    start: F,
    stop: Cell<bool>,
    starts: RefCell<Starts>,
}

impl<F: AsyncFn(SocketAddr, &str) -> Result<String, Status>> Starters<'_, F> {
    /// Sends every node a start each [`START_PACE`] until `stop`, whether or not
    /// it has answered the ones before: while all of them wait, a client that
    /// takes turns would send none. Then it waits for those under way.
    async fn run(&self) -> Result<()> {
        for node in self.nodes {
            ensure!(
                owner_at(self.leases, node).is_some(),
                "{node} owns no shard"
            );
        }
        let mut pace = interval(START_PACE);
        let mut under_way = Vec::new();
        poll_fn(|context| {
            // The tick also wakes this future after `stop`.
            while pace.poll_tick(context).is_ready() {
                if !self.stop.get() {
                    under_way.extend(self.nodes.map(|node| Box::pin(self.start(node))));
                }
            }
            let mut failed = None;
            under_way.retain_mut(|start| match start.as_mut().poll(context) {
                Poll::Pending => true,
                Poll::Ready(Ok(())) => false,
                Poll::Ready(Err(error)) => {
                    failed.get_or_insert(error);
                    false
                }
            });
            match failed {
                Some(error) => Poll::Ready(Err(error)),
                None if self.stop.get() && under_way.is_empty() => Poll::Ready(Ok(())),
                None => Poll::Pending,
            }
        })
        .await
    }

    /// Starts one run. It is sent again after every error, so that the starts
    /// also say when a node is back.
    async fn start(&self, node: SocketAddr) -> Result<()> {
        let id = std::iter::repeat_with(|| Uuid::new_v4().to_string())
            .find(|id| endpoint(self.leases, execution_shard(id)) == Some(node))
            .expect("the names don't end");
        let sent = Instant::now();
        let attempts = async {
            let mut retry = interval(Duration::from_millis(100));
            loop {
                retry.tick().await;
                let status = match (self.start)(node, &id).await {
                    Ok(run_id) => return Ok::<_, anyhow::Error>(run_id),
                    Err(status) => status,
                };
                if let Some(kind) = conflict_kind(&status) {
                    let mut starts = self.starts.borrow_mut();
                    starts.conflicts.count(&node.to_string(), kind);
                    self.stats.conflict(node, kind)?;
                } else {
                    let first = || (0, mask_log(&format!("{status}")));
                    let mut starts = self.starts.borrow_mut();
                    starts.refused.entry(node).or_insert_with(first).0 += 1;
                }
            }
        };
        let limit = PREPARE_LIMIT + START_LIMIT;
        let run_id = timeout(limit, attempts)
            .await
            .with_context(|| format!("{node} didn't take a start within {limit:?}"))?
            .with_context(|| format!("{START} on {node}"))?;
        self.starts.borrow_mut().taken.push(Start {
            node,
            sent,
            answered: Instant::now(),
            id,
            run_id,
        });
        Ok(())
    }

    /// Waits until each node has taken [`STEADY_STARTS`] sent since `since`.
    async fn steady(&self, since: Instant) {
        let mut tick = interval(Duration::from_millis(50));
        let few = |&node: &SocketAddr| {
            let starts = self.starts.borrow();
            starts.of(node).filter(|start| start.sent >= since).count() < STEADY_STARTS
        };
        while self.nodes.iter().any(few) {
            tick.tick().await;
        }
    }
}

/// Runs `prepare` while every node is asked for starts, from some time before
/// it to some time after it. Returns what it prepared, the starts that were
/// taken, and the verdict on all of them, so that the rest of the test can
/// still run after a bad one. `look` says whether the schema has changed.
async fn prepare_under_starts<T>(
    stats: &TrafficStats,
    leases: &Owners,
    nodes: [SocketAddr; 3],
    start: impl AsyncFn(SocketAddr, &str) -> Result<String, Status>,
    mut look: impl AsyncFnMut() -> Result<bool>,
    prepare: impl Future<Output = Result<T>>,
) -> Result<(T, Vec<Start>, Result<()>)> {
    let starters = Starters {
        stats,
        leases,
        nodes,
        start,
        stop: Cell::new(false),
        starts: RefCell::default(),
    };
    let preparing = async {
        starters.steady(Instant::now()).await;
        ensure!(!look().await?, "the schema was prepared before the test");
        stats.set_window(|window| window.begun = Some(Instant::now()));
        let looking = async {
            let mut tick = interval(Duration::from_millis(50));
            loop {
                tick.tick().await;
                let sent = Instant::now();
                if look().await? {
                    stats.set_window(|window| window.changed = Some(Instant::now()));
                    return pending::<Result<Infallible>>().await;
                }
                stats.unchanged(sent)?;
            }
        };
        let prepared = tokio::select! {
            biased;
            result = prepare => result?,
            Err(error) = looking => return Err(error),
        };
        let ended = Instant::now();
        stats.set_window(|window| window.ended = Some(ended));
        starters.steady(ended).await;
        starters.stop.set(true);
        Ok(prepared)
    };
    let ((), prepared) = tokio::try_join!(starters.run(), preparing)?;
    let Window {
        begun: Some(begun),
        changed: Some(changed),
        ended: Some(ended),
    } = stats.window.get()
    else {
        anyhow::bail!("the preparation ended before its first change was seen");
    };
    let starts = starters.starts.into_inner();
    let verdict = check_service(&starts, &nodes, [begun, changed, ended]);
    Ok((prepared, starts.taken, verdict))
}

/// Whether `prepare` has begun to change the schema. The table in which it
/// notes each migration is the first thing that it makes.
async fn schema_changed(connection: &mut PgConnection) -> Result<bool> {
    let tables: i64 = timeout(
        SERVICE_LIMIT,
        retry_conflicts(async || {
            sqlx::query_scalar(
                "SELECT count(*) FROM information_schema.tables
                 WHERE table_schema = current_schema() AND table_name = 'prepared_migration'",
            )
            .fetch_one(&mut *connection)
            .await
        }),
    )
    .await
    .context("looking for the first change of the schema")??;
    Ok(tables > 0)
}

/// Where a client reads which node owns a shard.
enum Directory<'a> {
    Store(&'a mut PgConnection),
    /// For the tests of the client itself, which have no store.
    Fixed(Owners),
}

impl Directory<'_> {
    async fn read(&mut self) -> Result<Owners> {
        match self {
            Self::Store(connection) => owners(connection).await,
            Self::Fixed(leases) => Ok(leases.clone()),
        }
    }
}

struct Traffic<'a> {
    directory: Directory<'a>,
    leases: Owners,
    restart: &'a Restart,
    stats: &'a TrafficStats,
}

impl Traffic<'_> {
    async fn call<T>(
        &mut self,
        name: &'static str,
        target: Target,
        task: Option<(Instant, &Work)>,
        mut rpc: impl AsyncFnMut(Client, bool) -> Result<T, Status>,
    ) -> Result<T> {
        let mut retry = interval(Duration::from_millis(250));
        let mut count = 0;
        let mut last = String::new();
        let mut node = None;
        let mut lost_reply = false;
        let started = Instant::now();
        loop {
            // A restart may begin during an attempt. Re-evaluate its scope
            // without resetting the time already spent on this call.
            let deadline = self.restart.deadline(started, target, task);
            ensure!(
                Instant::now() < deadline,
                "{name} exhausted its deadline after {count} attempts. Last response {last}"
            );
            let mut sent = false;
            let mut begun = started;
            let attempt = timeout_at(deadline, async {
                retry.tick().await;
                if count > 0 && !matches!(target, Target::Node(_)) {
                    self.leases = self.directory.read().await?;
                }
                node = match target {
                    Target::Node(addr) => Some(addr),
                    Target::Execution(shard) | Target::Poll(shard) => endpoint(&self.leases, shard),
                };
                let Some(addr) = node else {
                    return Ok::<_, anyhow::Error>(Err(Status::unavailable(
                        "lease has no owner endpoint",
                    )));
                };
                begun = Instant::now();
                let reply = timeout(ATTEMPT_LIMIT, async {
                    let client = Client::connect(format!("http://{addr}"))
                        .await
                        .map_err(|error| Status::unavailable(format!("connect: {error:#}")))?;
                    sent = true;
                    rpc(client, lost_reply).await
                })
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("attempt timed out")));
                if let Err(status) = &reply {
                    lost_reply |= may_have_lost_reply(sent, status);
                }
                Ok(reply)
            })
            .await;
            let reply = match attempt {
                Ok(result) => result?,
                Err(_) if self.restart.deadline(started, target, task) > deadline => {
                    lost_reply |= sent;
                    count += 1;
                    continue;
                }
                Err(_) => anyhow::bail!(
                    "{name} node={node:?} reached {:?} call limit after {count} attempts. Last response {last}",
                    deadline - started
                ),
            };
            count += 1;
            let (code, message) = match &reply {
                Ok(_) => (Code::Ok, ""),
                Err(status) => (status.code(), status.message()),
            };
            let status = format!(
                "{name} node={node:?} code={code:?} message={:?}",
                mask_log(message)
            );
            if status != last {
                println!("{status} count={count}");
                last = status;
            }
            let error = match reply {
                Ok(response) => return Ok(response),
                Err(error) => error,
            };
            if let (Some(node), Some(kind)) = (node, conflict_kind(&error)) {
                self.stats.conflict(node, kind).context(last.clone())?;
            }
            // The next attempt finds the node gone, which is a refused
            // connection and UNAVAILABLE. The deadline above ends a call that
            // the node leaves waiting for too long.
            let cut =
                lost_connection(&error) && node.is_some_and(|node| self.restart.cut(node, begun));
            ensure!(
                cut || on_error(&error, false, false) == Step::Retry,
                "{last} count={count}"
            );
        }
    }

    async fn info(&mut self, node: SocketAddr) -> Result<GetSystemInfoResponse> {
        self.call(
            "GetSystemInfo",
            Target::Node(node),
            None,
            async |mut client, _| {
                Ok(client
                    .get_system_info(GetSystemInfoRequest::default())
                    .await?
                    .into_inner())
            },
        )
        .await
    }

    /// The version of the program at `node`. `GetSystemInfo` names the version of
    /// Temporal that it is compatible with instead.
    async fn version(&mut self, node: SocketAddr) -> Result<String> {
        self.call(
            "GetClusterInfo",
            Target::Node(node),
            None,
            async |mut client, _| {
                Ok(client
                    .get_cluster_info(GetClusterInfoRequest::default())
                    .await?
                    .into_inner()
                    .server_version)
            },
        )
        .await
    }

    async fn workflow(&mut self, node: SocketAddr) -> Result<()> {
        let mut retry = interval(Duration::from_millis(250));
        let limit = self.restart.limit(Instant::now(), Target::Node(node));
        let work = timeout(limit, async {
            loop {
                if let Some(work) = choose_work(node, &self.leases) {
                    return Ok::<_, anyhow::Error>(work);
                }
                retry.tick().await;
                self.leases = self.directory.read().await?;
            }
        })
        .await
        .with_context(|| format!("no execution or queue owner for {node} within {limit:?}"))??;
        if let Err(error) = self.run(&work).await {
            for (kind, shard) in [("workflow", work.execution), ("queue", work.poll)] {
                match lease(&self.leases, shard) {
                    Some((owner, epoch, endpoint)) => println!(
                        "{}",
                        mask_log(&format!(
                            "{kind} shard={} owner={owner:?} epoch={epoch} endpoint={endpoint:?}",
                            shard.0
                        ))
                    ),
                    None => println!("{kind} shard={} missing lease row", shard.0),
                }
            }
            return Err(error.context(format!(
                "workflow {} through {node}, queue {}",
                work.id, work.queue
            )));
        }
        Ok(())
    }

    async fn start(&mut self, name: &'static str, id: &str, queue: &str) -> Result<String> {
        let request = start_request(id, queue);
        self.call(
            name,
            Target::Execution(execution_shard(id)),
            None,
            async |mut client, _| {
                Ok(client
                    .start_workflow_execution(request.clone())
                    .await?
                    .into_inner()
                    .run_id)
            },
        )
        .await
    }

    /// Replays a start that was answered with `run_id`. A repeated request must
    /// name the same run (service/history/api/startworkflow/api.go:338-348,571-583
    /// @ v1.32.0), so another ID means that the first run was lost.
    async fn replay(&mut self, id: &str, queue: &str, run_id: &str) -> Result<()> {
        let repeated = self
            .start("StartWorkflowExecution replay", id, queue)
            .await?;
        check_start(run_id, &repeated)
    }

    async fn run(&mut self, work: &Work) -> Result<()> {
        let queue = TaskQueue {
            name: work.queue.clone(),
            ..Default::default()
        };
        let run_id = self.start(START, &work.id, &work.queue).await?;
        self.replay(&work.id, &work.queue, &run_id).await?;
        let execution = WorkflowExecution {
            workflow_id: work.id.clone(),
            run_id,
        };
        self.finish(work, &queue, &execution).await?;
        let description = self.describe(work, &execution).await?;
        check_completed(&execution, description)
    }

    async fn describe(
        &mut self,
        work: &Work,
        execution: &WorkflowExecution,
    ) -> Result<DescribeWorkflowExecutionResponse> {
        self.call(
            "DescribeWorkflowExecution",
            Target::Execution(work.execution),
            None,
            async |mut client, _| {
                Ok(client
                    .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                        namespace: "default".into(),
                        execution: Some(execution.clone()),
                    })
                    .await?
                    .into_inner())
            },
        )
        .await
    }

    async fn finish(
        &mut self,
        work: &Work,
        queue: &TaskQueue,
        execution: &WorkflowExecution,
    ) -> Result<()> {
        let started = Instant::now();
        let task = Some((started, work));
        let mut tick = interval(Duration::from_millis(250));
        loop {
            timeout_at(self.restart.task_deadline(started, work), tick.tick()).await?;
            let response = self
                .call(
                    "PollWorkflowTaskQueue",
                    Target::Poll(work.poll),
                    task,
                    async |mut client, _| {
                        let mut request = Request::new(PollWorkflowTaskQueueRequest {
                            namespace: "default".into(),
                            task_queue: Some(queue.clone()),
                            identity: "worker".into(),
                            ..Default::default()
                        });
                        request.set_timeout(ATTEMPT_LIMIT);
                        Ok(client.poll_workflow_task_queue(request).await?.into_inner())
                    },
                )
                .await?;
            if let Some(task_token) = polled_token(response, execution)? {
                let request = RespondWorkflowTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token,
                    identity: "worker".into(),
                    commands: vec![Command {
                        command_type: CommandType::CompleteWorkflowExecution as i32,
                        attributes: Some(Attributes::CompleteWorkflowExecutionCommandAttributes(
                            CompleteWorkflowExecutionCommandAttributes::default(),
                        )),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let step = self
                    .call(
                        "RespondWorkflowTaskCompleted",
                        Target::Execution(work.execution),
                        task,
                        async |mut client, lost| match client
                            .respond_workflow_task_completed(request.clone())
                            .await
                        {
                            Ok(_) => Ok(Step::Verify),
                            Err(status) => match on_error(&status, true, lost) {
                                step @ (Step::Repoll | Step::Look | Step::Verify) => {
                                    println!("completion {:?}, next step {step:?}", status.code());
                                    Ok(step)
                                }
                                _ => Err(status),
                            },
                        },
                    )
                    .await?;
                if step == Step::Verify
                    || step == Step::Look
                        && is_over(execution, self.describe(work, execution).await?)?
                {
                    return Ok(());
                }
            }
            let until = self.restart.task_deadline(started, work);
            self.leases = timeout_at(until, self.directory.read())
                .await
                .context("deadline refreshing routes for another poll")??;
        }
    }
}

#[test]
fn chooses_local_execution_and_polls_locally_when_possible() {
    let [first, second, third] =
        [7101, 7102, 7103].map(|port| SocketAddr::from(([127, 0, 0, 1], port)));
    let leases = (0..SHARDS as u32)
        .map(|shard| {
            let node = match shard {
                2 => first,
                31 => third,
                _ => second,
            };
            let mut key = *b"tokeira-shard-id";
            key[12..].copy_from_slice(&shard.to_be_bytes());
            (
                Uuid::from_bytes(key),
                (Some(node.to_string()), 1, Some(node.to_string())),
            )
        })
        .collect();
    for node in [first, second, third] {
        let work = choose_work(node, &leases).unwrap();
        let execution = execution_home_bundle(
            DEFAULT_NAMESPACE_ID.0.as_bytes(),
            work.id.as_bytes(),
            SHARDS as u32,
        );
        assert_eq!(work.execution, execution);
        assert_eq!(endpoint(&leases, execution), Some(node));
        let partition = workflow_queue_partition(DEFAULT_NAMESPACE_ID, &work.queue, PARTITIONS);
        assert_eq!(work.poll, bundle_for_partition(partition, SHARDS as u32));
        if node == third {
            assert_eq!(work.execution, ShardId(31));
            assert!(matches!(endpoint(&leases, work.poll), Some(owner) if owner != third));
        } else {
            assert_eq!(endpoint(&leases, work.poll), Some(node));
        }
    }
    assert!(choose_work(third, &Owners::new()).is_none());
}

#[test]
fn startup_releases_one_cycle_only_if_a_node_owns_nothing() {
    let nodes = [7101, 7102, 7103].map(|port| SocketAddr::from(([127, 0, 0, 1], port)));
    let key = Uuid::from_u128;
    let lease = |node: SocketAddr| (Some(node.to_string()), 1, Some(node.to_string()));
    let mut leases: Owners = (0..SHARDS as u128)
        .map(|i| (key(i), lease(nodes[0])))
        .collect();
    let keys = startup_shards(&leases, &nodes).unwrap();
    assert_eq!(keys, [key(0), key(1), key(2)]);
    leases.insert(key(1), lease(nodes[1]));
    assert_eq!(startup_shards(&leases, &nodes).unwrap(), keys);
    leases.insert(key(2), lease(nodes[2]));
    assert!(startup_shards(&leases, &nodes).unwrap().is_empty());

    let now = Instant::now();
    let until = now + Duration::from_secs(30);
    let restart = Restart {
        startup: Some((until, keys)),
        ..Default::default()
    };
    for target in [Target::Execution(ShardId(1)), Target::Poll(ShardId(2))] {
        assert_eq!(restart.limit(now, target), RESTART_LIMIT);
        assert_eq!(restart.limit(until, target), SERVICE_LIMIT);
    }
    assert_eq!(
        restart.limit(now, Target::Execution(ShardId(3))),
        SERVICE_LIMIT
    );
    let absent = SocketAddr::from(([127, 0, 0, 1], 7104));
    assert_eq!(
        restart
            .fallback(&leases, &leases, absent, &[], 3)
            .unwrap()
            .unwrap(),
        [key(3), key(4), key(5)]
    );
    let mut after = leases.clone();
    after.get_mut(&key(1)).unwrap().1 += 1;
    assert!(restart.check(&leases, &after).is_err());
}

fn three_nodes() -> [SocketAddr; 3] {
    [7101, 7102, 7103].map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
}

#[test]
fn each_node_is_judged_by_its_own_starts() {
    let [first, second, _] = three_nodes();
    let base = Instant::now();
    // The preparation takes 4 seconds, and the schema changes in the last 3.
    let window = [1000, 2000, 5000].map(|ms| base + Duration::from_millis(ms));
    // The starts of the second node, by when they were sent and answered. The
    // first node has two good ones.
    let check = |times: &[(u64, u64)], failed, refused: &[(SocketAddr, (usize, String))]| {
        let start = |node, (sent, answered)| Start {
            node,
            sent: base + Duration::from_millis(sent),
            answered: base + Duration::from_millis(answered),
            id: String::new(),
            run_id: String::new(),
        };
        let good = [(2000, 5100), (5000, 5100)].map(|times| start(first, times));
        let mut conflicts = Tally::default();
        for kind in Kind::ALL.into_iter().cycle().take(failed) {
            conflicts.count(&second.to_string(), kind);
        }
        let starts = Starts {
            taken: good
                .into_iter()
                .chain(times.iter().map(|&times| start(second, times)))
                .collect(),
            conflicts,
            refused: refused.iter().cloned().collect(),
        };
        check_service(&starts, &[first, second], window)
    };
    check(
        &[(0, 7000), (4999, 5100), (5000, 8000)],
        excused::LIMIT,
        &[],
    )
    .unwrap();
    let after = (5000, 5100);
    let within = (3000, 5100);
    let refused = [(second, (1, "stopped".to_owned()))];
    for (times, failed, refused, problem) in [
        (&[(1999, 5100), after][..], 0, &[][..], "took no start"),
        (&[within, (0, 7001), after], 0, &[], "left a start waiting"),
        (&[within, (5000, 8001)], 0, &[], "for a start after the"),
        (&[within], 0, &[], "for a start after the"),
        (&[within, after], excused::LIMIT + 1, &[], "INTERNAL"),
        (&[within, after], 0, &refused, "refused 1 starts"),
    ] {
        let error = check(times, failed, refused).unwrap_err().to_string();
        assert!(error.starts_with(&second.to_string()), "{error}");
        assert!(error.contains(problem), "{problem}: {error}");
        assert!(!error.contains("; "), "one problem only: {error}");
    }
}

/// Plays a preparation of four seconds in virtual time. The schema changes
/// from the end of the first second on. Both arguments and the result of
/// `answer` count the milliseconds since the preparation began: it says when a
/// node answers a start that arrives, or refuses it. Before the preparation,
/// every node takes them at once. Returns the verdict on the starts.
async fn play_preparation(
    stats: &TrafficStats,
    answer: impl Fn(SocketAddr, u64) -> Result<u64, Status>,
) -> Result<()> {
    let nodes = three_nodes();
    let leases: Owners = (0..SHARDS)
        .map(|shard| {
            let address = nodes[shard % nodes.len()].to_string();
            let lease = (Some(address.clone()), 1, Some(address));
            (Uuid::from_u128(shard as u128), lease)
        })
        .collect();
    let begun = Cell::new(None::<Instant>);
    let start = async |node: SocketAddr, id: &str| {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Some(at) = begun.get() {
            let now = u64::try_from(at.elapsed().as_millis()).expect("a few seconds");
            let answered = Duration::from_millis(answer(node, now)?);
            tokio::time::sleep_until(at + answered).await;
        }
        Ok(id.to_owned())
    };
    let look = async || {
        let changed = |at: Instant| at.elapsed() >= Duration::from_secs(1);
        Ok(begun.get().is_some_and(changed))
    };
    let prepare = async {
        begun.set(Some(Instant::now()));
        tokio::time::sleep(Duration::from_secs(4)).await;
        Ok(())
    };
    let ((), _, verdict) =
        prepare_under_starts(stats, &leases, nodes, start, look, prepare).await?;
    verdict
}

/// Beside a fleet of which every node is of 0.9.1.
fn beside_previous() -> TrafficStats {
    TrafficStats::previous(&three_nodes())
}

/// Nodes that refuse starts from one moment to another.
fn refuse(
    nodes: &[SocketAddr],
    from: u64,
    to: u64,
) -> impl Fn(SocketAddr, u64) -> Result<u64, Status> {
    move |node, now| {
        if nodes.contains(&node) && (from..to).contains(&now) {
            Err(Status::unavailable("stopped"))
        } else {
            Ok(now)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn starts_answered_before_the_first_change_dont_hide_an_outage_after_it() {
    let nodes = three_nodes();
    // The nodes took starts until then, which used to be enough.
    let error = play_preparation(&beside_previous(), refuse(&nodes, 1000, 4100))
        .await
        .unwrap_err()
        .to_string();
    for node in nodes {
        assert!(error.contains(&format!("{node} refused")), "{error}");
    }
}

#[tokio::test(start_paused = true)]
async fn nodes_that_serve_dont_hide_one_that_refuses_everything() {
    let [first, second, third] = three_nodes();
    let error = play_preparation(&beside_previous(), refuse(&[second], 0, 4100))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(&format!("{second} refused")), "{error}");
    for node in [first, third] {
        assert!(!error.contains(&node.to_string()), "{error}");
    }
    // One that doesn't come back ends the test.
    let error = play_preparation(&beside_previous(), refuse(&[second], 0, u64::MAX))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(&format!("{second} didn't take")), "{error}");
}

#[tokio::test(start_paused = true)]
async fn starts_may_wait_until_shortly_after_the_preparation() {
    let play = async |from: u64, to: u64| {
        let hold = |_, now| Ok(if (from..to).contains(&now) { to } else { now });
        play_preparation(&beside_previous(), hold).await
    };
    // This is what 0.9.1 does: no answer until the last change is over.
    play(900, 4300).await.unwrap();
    let error = play(0, 7200).await.unwrap_err().to_string();
    assert!(error.contains("left a start waiting"), "{error}");
    let error = play(4050, 7200).await.unwrap_err().to_string();
    assert!(!error.contains("left a start waiting"), "{error}");
    assert!(error.contains("for a start after the"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn only_a_schema_change_beside_the_previous_release_explains_a_conflict() {
    let nodes = three_nodes();
    for (text, kind, counts) in [
        (
            "schema has been updated by another transaction (OC001)",
            Kind::Conflict,
            [1, 0],
        ),
        (
            "lane OCC retry exhausted after 6 conflicts for RunKey(r): DSQL serialization conflict",
            Kind::Exhausted,
            [0, 1],
        ),
    ] {
        // Each node answers one start with it, the first after `from`.
        let conflict = |from: u64| {
            let answered = RefCell::new(Vec::new());
            move |node: SocketAddr, now: u64| {
                let mut answered = answered.borrow_mut();
                if now < from || answered.contains(&node) {
                    return Ok(now);
                }
                answered.push(node);
                Err(Status::internal(text))
            }
        };
        let stats = beside_previous();
        let answered = || stats.conflict(nodes[0], kind);
        assert!(answered().is_err(), "before the preparation");

        let stats = beside_previous();
        play_preparation(&stats, conflict(1300)).await.unwrap();
        assert_eq!(
            *stats.phases.borrow(),
            BTreeMap::from([("while the schema changed", 3)])
        );
        let counted = nodes.map(|node| stats.excused.borrow().of(&node.to_string()));
        assert_eq!(counted, [counts; 3]);
        let answered = || stats.conflict(nodes[0], kind);
        answered().unwrap();
        let ended = stats.window.get().ended.unwrap();
        tokio::time::advance(ended + excused::TAIL - Instant::now()).await;
        answered().unwrap();
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(answered().is_err(), "long after the preparation");

        // The look that follows still finds the schema unchanged.
        let error = play_preparation(&beside_previous(), conflict(500))
            .await
            .unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("before the first change"), "{error}");

        // The third node is of this release.
        let error = play_preparation(&TrafficStats::previous(&nodes[..2]), conflict(1300))
            .await
            .unwrap_err();
        let error = format!("{error:#}");
        let wrong = format!("{}, which isn't of 0.9.1, answered", nodes[2]);
        assert!(error.contains(&wrong), "{error}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_warm_up_outlasts_the_longer_limit_of_released_shards() {
    let restart = Restart {
        startup: Some((
            Instant::now() + Duration::from_secs(30),
            vec![Uuid::from_u128(1)],
        )),
        ..Default::default()
    };
    let limit = || restart.limit(Instant::now(), Target::Execution(ShardId(1)));
    assert_eq!(limit(), RESTART_LIMIT);
    for (restart, expected) in [(&restart, 8), (&Restart::default(), 1)] {
        let mut workflows = 0;
        warm_up(restart, async || {
            workflows += 1;
            tokio::time::sleep(Duration::from_secs(4)).await;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(workflows, expected);
    }
    assert_eq!(limit(), SERVICE_LIMIT);
}

#[tokio::test(start_paused = true)]
async fn route_retries_any_failure_within_one_service_limit() {
    let mut attempts = 0;
    retry_route(async || {
        attempts += 1;
        ensure!(attempts > 1, "unexpected reply");
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(attempts, 2);
    let begin = Instant::now();
    assert!(
        retry_route(async || anyhow::bail!("wrong epoch"))
            .await
            .is_err()
    );
    assert_eq!(begin.elapsed(), SERVICE_LIMIT);
}

#[test]
fn restart_releases_by_incarnation_and_only_forces_placement_after_a_strict_check() {
    let node = SocketAddr::from(([127, 0, 0, 1], 7103));
    let key = Uuid::from_u128;
    let before: Owners = (0..10)
        .map(|i| {
            let (id, endpoint) = if i % 3 == 1 {
                ("departed", node.to_string())
            } else {
                ("other", "127.0.0.1:7101".into())
            };
            (key(i), (Some(id.into()), 3, Some(endpoint)))
        })
        .collect();
    let keys = departed_shards(&before, "departed");
    assert_eq!(keys, [key(1), key(4), key(7)]);
    let restart = Restart::default();
    restart.released.replace(keys.clone());
    let mut after = before.clone();
    for id in &keys {
        after.insert(*id, (Some("replacement".into()), 5, Some(node.to_string())));
    }
    assert!(departed_shards(&after, "departed").is_empty());
    let protected = [key(2), key(5)];
    let fallback = |leases: &Owners| restart.fallback(&before, leases, node, &protected, 3);
    assert!(fallback(&after).unwrap().is_none());
    for id in keys {
        after.insert(id, (Some("other".into()), 5, Some("127.0.0.1:7101".into())));
    }
    let extra = fallback(&after).unwrap().unwrap();
    assert_eq!(extra, [key(6), key(7), key(8)]);
    for slot in 0..3 {
        assert!(extra.iter().any(|key| key.as_u128() % 3 == slot));
    }
    after.get_mut(&key(6)).unwrap().1 += 1;
    assert!(fallback(&after).is_err());
    restart.released.borrow_mut().extend(extra);
    restart.check(&before, &after).unwrap();
    after.get_mut(&key(2)).unwrap().0 = None;
    assert!(restart.check(&before, &after).is_err());
    assert!(fallback_shards(&after, &[key(2), key(5), key(8)], 3).is_err());
}

#[test]
fn retry_only_serialization_conflicts() {
    assert!(retry_sql(Some("40001")));
    for code in [None, Some("40003"), Some("42P01")] {
        assert!(!retry_sql(code));
    }
}

#[test]
fn only_a_completion_can_switch_tokens_or_verify_a_lost_reply() {
    let on_code = |code, completing, lost| on_error(&Status::new(code, ""), completing, lost);
    let may_be_lost = |sent, code| may_have_lost_reply(sent, &Status::new(code, ""));
    for code in [Code::DeadlineExceeded, Code::Unavailable] {
        assert!(!may_be_lost(false, code));
        assert!(may_be_lost(true, code));
    }
    assert!(!may_be_lost(true, Code::ResourceExhausted));
    assert!(!may_be_lost(true, Code::Aborted));
    assert!(!may_be_lost(true, Code::Unknown));
    for code in [
        Code::Unavailable,
        Code::ResourceExhausted,
        Code::DeadlineExceeded,
    ] {
        assert_eq!(on_code(code, false, false), Step::Retry);
        assert_eq!(on_code(code, true, true), Step::Retry);
    }
    assert_eq!(on_code(Code::Aborted, false, false), Step::Retry);
    assert_eq!(on_code(Code::Aborted, true, false), Step::Repoll);
    assert_eq!(on_code(Code::Aborted, true, true), Step::Look);
    assert_eq!(on_code(Code::NotFound, false, true), Step::Fail);
    assert_eq!(on_code(Code::NotFound, true, false), Step::Fail);
    assert_eq!(on_code(Code::NotFound, true, true), Step::Verify);
    assert_eq!(on_code(Code::InvalidArgument, false, false), Step::Fail);
    // What a client says of a cut connection. A server can send it too.
    assert_eq!(on_code(Code::Unknown, false, false), Step::Fail);
}

/// Polls through `node`, which owns the shard, and says how the call ended.
/// The node cuts the first poll off and answers the next one with `then`, or
/// without it cuts every poll off. The call began `ago`.
async fn poll_through(
    restart: &Restart,
    node: SocketAddr,
    then: Option<Result<(), Status>>,
    ago: Duration,
) -> Result<bool> {
    let shard = ShardId(2);
    let key = Uuid::from_u128(u128::from(shard.0));
    restart.released.replace(vec![key]);
    let lease = (Some("owner".to_owned()), 1, Some(node.to_string()));
    let leases = Owners::from([(key, lease)]);
    let work = Work {
        id: String::new(),
        queue: String::new(),
        execution: shard,
        poll: shard,
    };
    let mut traffic = Traffic {
        directory: Directory::Fixed(leases.clone()),
        leases,
        restart,
        stats: &TrafficStats::default(),
    };
    let task = Some((Instant::now() - ago, &work));
    traffic
        .call(
            "PollWorkflowTaskQueue",
            Target::Poll(shard),
            task,
            async |mut client, lost| {
                if let (true, Some(answer)) = (lost, &then) {
                    return answer.clone().map(|()| lost);
                }
                let request = PollWorkflowTaskQueueRequest::default();
                client.poll_workflow_task_queue(request).await?;
                Ok(lost)
            },
        )
        .await
}

#[tokio::test]
async fn only_the_restart_excuses_a_cut_connection() -> Result<()> {
    let node = excused::cutting_server().await?;
    let begun = Instant::now();
    let restarting = |node, listened| {
        let restart = Restart::default();
        restart.node.set(Some(node));
        restart.listened.set(listened);
        restart
    };
    let now = Duration::ZERO;
    // It counts as a reply that may be lost.
    let again = Some(begun + RESTART_LIMIT);
    for restart in [restarting(node, None), restarting(node, again)] {
        assert!(poll_through(&restart, node, Some(Ok(())), now).await?);
    }
    // An answer of the restarted node isn't excused, also not with the text
    // that a client gives to a cut connection.
    for answer in [
        Status::invalid_argument("stopped"),
        Status::unknown("transport error"),
    ] {
        let code = format!("code={:?}", answer.code());
        let error = poll_through(&restarting(node, None), node, Some(Err(answer)), now)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&code), "{error}");
        assert!(error.ends_with("count=2"), "{error}");
    }
    let [other, ..] = three_nodes();
    for restart in [
        Restart::default(),
        restarting(other, None),
        // The node had come back before this call.
        restarting(node, Some(begun)),
    ] {
        let error = poll_through(&restart, node, Some(Ok(())), now)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&format!("node=Some({node})")), "{error}");
        assert!(error.ends_with("count=1"), "{error}");
    }
    // It never comes back, and the last of the 70 seconds is running.
    let ago = RESTART_LIMIT - Duration::from_secs(1);
    let error = poll_through(&restarting(node, None), node, None, ago)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("call limit") || error.contains("exhausted its deadline"),
        "{error}"
    );
    Ok(())
}

#[test]
fn only_internal_schema_conflicts_retry_the_same_request() {
    let conflict = "database error: schema has changed (OC001)";
    let exhausted = "lane OCC retry exhausted after 6 conflicts for RunKey(r)";
    for completing in [false, true] {
        for lost in [false, true] {
            for (message, step) in [
                (conflict, Step::Retry),
                (exhausted, Step::Retry),
                ("", Step::Fail),
                ("storage unavailable", Step::Fail),
                ("OC000", Step::Fail),
            ] {
                let status = Status::internal(message);
                assert_eq!(on_error(&status, completing, lost), step, "{message}");
            }
        }
    }
    for message in [conflict, exhausted] {
        assert!(!may_have_lost_reply(true, &Status::internal(message)));
        let other = Status::invalid_argument(message);
        assert_eq!(on_error(&other, false, false), Step::Fail);
        assert_eq!(conflict_kind(&other), None);
    }
}

#[test]
fn retries_follow_one_run_from_the_first_reply_to_successful_completion() {
    let execution = WorkflowExecution {
        workflow_id: "example".into(),
        run_id: "first".into(),
    };
    assert!(check_start("", "").is_err());
    assert!(check_start(&execution.run_id, "second").is_err());
    check_start(&execution.run_id, "first").unwrap();
    assert_eq!(polled_token(Default::default(), &execution).unwrap(), None);
    let mut response = PollWorkflowTaskQueueResponse {
        task_token: vec![1],
        workflow_execution: Some(execution.clone()),
        ..Default::default()
    };
    assert_eq!(
        polled_token(response.clone(), &execution).unwrap(),
        Some(vec![1])
    );
    response.workflow_execution.as_mut().unwrap().run_id = "second".into();
    assert!(polled_token(response, &execution).is_err());
    assert!(check_completed(&execution, Default::default()).is_err());
    let describe = |run: &WorkflowExecution, status| DescribeWorkflowExecutionResponse {
        workflow_execution_info: Some(WorkflowExecutionInfo {
            execution: Some(run.clone()),
            status,
            ..Default::default()
        }),
        ..Default::default()
    };
    let completed = WorkflowExecutionStatus::Completed as i32;
    check_completed(&execution, describe(&execution, completed)).unwrap();
    // A completion whose reply was lost either ended the run or didn't.
    let over = |status: WorkflowExecutionStatus| {
        let description = describe(&execution, status as i32);
        is_over(&execution, description).ok()
    };
    assert_eq!(over(WorkflowExecutionStatus::Completed), Some(true));
    assert_eq!(over(WorkflowExecutionStatus::Running), Some(false));
    assert_eq!(over(WorkflowExecutionStatus::TimedOut), None);
    let other = WorkflowExecution {
        run_id: "second".into(),
        ..execution.clone()
    };
    assert!(check_completed(&execution, describe(&other, completed)).is_err());
    for status in [
        WorkflowExecutionStatus::Running,
        WorkflowExecutionStatus::Terminated,
        WorkflowExecutionStatus::Failed,
    ] {
        assert!(check_completed(&execution, describe(&execution, status as i32)).is_err());
    }
}

#[test]
fn only_the_restart_and_released_shards_get_time_to_recover() {
    let restart = Restart::default();
    let node = SocketAddr::from(([127, 0, 0, 1], 7103));
    let other = SocketAddr::from(([127, 0, 0, 1], 7101));
    let work = Work {
        execution: ShardId(4),
        poll: ShardId(2),
        id: String::new(),
        queue: String::new(),
    };
    let start = Instant::now();
    let short = Duration::from_secs(10);
    let long = Duration::from_secs(70);
    let task = Some((start, &work));
    let poll = Target::Poll(work.poll);
    let execution = Target::Execution(work.execution);
    assert_eq!(restart.limit(start, Target::Node(node)), short);
    assert_eq!(restart.task_deadline(start, &work), start + short);
    restart.node.set(Some(node));
    restart.released.borrow_mut().push(Uuid::from_u128(4));
    assert_eq!(restart.limit(start, Target::Node(node)), long);
    assert_eq!(restart.limit(start, Target::Node(other)), short);
    assert_eq!(restart.limit(start, execution), long);
    assert_eq!(restart.limit(start, poll), short);
    assert_eq!(restart.deadline(start, poll, task), start + short);
    assert_eq!(
        restart.deadline(start + short, execution, task),
        start + long
    );
    restart.released.replace(vec![Uuid::from_u128(2)]);
    assert_eq!(restart.limit(start, execution), short);
    assert_eq!(restart.limit(start, poll), long);
    assert_eq!(restart.deadline(start + short, poll, task), start + long);
    assert_eq!(
        restart.deadline(start + short, execution, task),
        start + short + short
    );
}

#[test]
fn masks_both_kinds_of_key_id_in_diagnostics() {
    let text = format!(
        "α={}{}; session=\"{}{}\" {}",
        "AKIA",
        "X".repeat(16),
        "ASIA",
        "Y".repeat(16),
        "AKIA12"
    );
    assert_eq!(
        mask_log(&text),
        "α=[redacted]; session=\"[redacted]\" [redacted]"
    );
    assert_eq!(
        mask_log("unavailable on 127.0.0.1:7101"),
        "unavailable on 127.0.0.1:7101"
    );
}

/// Three nodes of this release that start together on an empty store, once every
/// shard has an owner.
async fn new_fleet(settings: &Settings) -> Result<(PgConnection, Fleet, Owners)> {
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut db = connect(&factory).await?;
    require_empty(&mut db).await?;
    // Distributed listeners require setup, which completes every conversion marker.
    timeout(
        SETUP_LIMIT,
        MigrationRunner::embedded().apply_connection(&mut db, SHARDS as u32),
    )
    .await
    .context("installing the schema")??;
    let fleet = Fleet::start_together(settings).await?;
    // The last node to register may own none. No shard moves for balance.
    let leases = settled(&mut db, &fleet, None, |_| false).await?;
    Ok((db, fleet, leases))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, current binaries and loopback"]
async fn three_current_nodes_start_together_and_serve_on_a_new_store() -> Result<()> {
    Settings::current()?.with_logs(current_nodes).await
}

async fn current_nodes(settings: &Settings) -> Result<()> {
    let (mut db, fleet, leases) = new_fleet(settings).await?;
    let owning: Vec<_> = fleet
        .nodes
        .iter()
        .map(|node| node.grpc)
        .filter(|&node| owner_at(&leases, node).is_some())
        .collect();
    println!("{} of {} nodes own shards", owning.len(), fleet.nodes.len());
    ensure!(!owning.is_empty(), "no node of the fleet owns a shard");
    let mut traffic = Traffic {
        directory: Directory::Store(&mut db),
        restart: &Restart::default(),
        stats: &TrafficStats::default(),
        leases,
    };
    for node in &fleet.nodes {
        let version = traffic.version(node.grpc).await?;
        ensure!(
            version == tokeira_build_info::SERVER_VERSION,
            "{} serves {version}, expected {}",
            node.grpc,
            tokeira_build_info::SERVER_VERSION
        );
    }
    for node in owning {
        traffic.workflow(node).await?;
    }
    Ok(())
}

/// How long the worker's own queue has for a query before the ordinary queue gets it.
const STICKY_LIMIT: Duration = Duration::from_secs(3);
/// A query may take 30 seconds, so one that is answered later than this took a detour.
const QUERY_LIMIT: Duration = Duration::from_secs(20);

/// A queue and the node that gives out its tasks.
struct QueueHome {
    node: SocketAddr,
    queue: TaskQueue,
}

/// A name whose shard belongs to `node`, if the node owns one of the shards that
/// `shard_of` can give.
fn name_at(leases: &Owners, node: SocketAddr, shard_of: fn(&str) -> ShardId) -> Option<String> {
    std::iter::repeat_with(|| Uuid::new_v4().to_string())
        .take(10_000)
        .find(|name| endpoint(leases, shard_of(name)) == Some(node))
}

/// Queries `execution` at `owner` while a worker waits at `home`. The worker sends its
/// answer to `through`. Returns how long the caller waited.
async fn query_through(
    owner: SocketAddr,
    execution: &WorkflowExecution,
    home: &QueueHome,
    through: SocketAddr,
) -> Result<Duration> {
    let answer = Payloads {
        payloads: vec![Payload {
            data: Uuid::new_v4().as_bytes().to_vec(),
            ..Default::default()
        }],
    };
    let ask = async {
        let mut client = Client::connect(format!("http://{owner}")).await?;
        let began = Instant::now();
        let reply = client
            .query_workflow(QueryWorkflowRequest {
                namespace: "default".into(),
                execution: Some(execution.clone()),
                query: Some(WorkflowQuery {
                    query_type: "state".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .context("the query")?
            .into_inner();
        ensure!(
            reply.query_result.as_ref() == Some(&answer),
            "the caller got something else than the worker's answer"
        );
        Ok::<_, anyhow::Error>(began.elapsed())
    };
    let work = async {
        let mut client = Client::connect(format!("http://{}", home.node)).await?;
        let task = loop {
            let mut request = Request::new(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(home.queue.clone()),
                identity: "worker".into(),
                ..Default::default()
            });
            request.set_timeout(QUERY_LIMIT);
            let task = client
                .poll_workflow_task_queue(request)
                .await
                .context("the worker's poll")?
                .into_inner();
            if !task.task_token.is_empty() {
                break task;
            }
        };
        ensure!(
            task.query.is_some() && task.workflow_execution.as_ref() == Some(execution),
            "the worker got another task than the query"
        );
        Client::connect(format!("http://{through}"))
            .await?
            .respond_query_task_completed(RespondQueryTaskCompletedRequest {
                namespace: "default".into(),
                task_token: task.task_token,
                completed_type: QueryResultType::Answered as i32,
                query_result: Some(answer.clone()),
                ..Default::default()
            })
            .await
            .context("the worker's answer")?;
        Ok(())
    };
    let (waited, ()) = timeout(QUERY_LIMIT, async { tokio::try_join!(ask, work) })
        .await
        .context("no answer in time")??;
    Ok(waited)
}

impl Traffic<'_> {
    /// Starts a run whose first task leaves it open and idle. If `sticky` is given,
    /// the worker keeps the run in its cache and wants its next tasks there.
    async fn idle_run(&mut self, work: &Work, sticky: Option<&TaskQueue>) -> Result<String> {
        let run_id = self.start(START, &work.id, &work.queue).await?;
        let execution = WorkflowExecution {
            workflow_id: work.id.clone(),
            run_id: run_id.clone(),
        };
        let task_token = timeout(SERVICE_LIMIT, async {
            loop {
                let response = self
                    .call(
                        "PollWorkflowTaskQueue",
                        Target::Poll(work.poll),
                        None,
                        async |mut client, _| {
                            let mut request = Request::new(PollWorkflowTaskQueueRequest {
                                namespace: "default".into(),
                                task_queue: Some(TaskQueue {
                                    name: work.queue.clone(),
                                    ..Default::default()
                                }),
                                identity: "worker".into(),
                                ..Default::default()
                            });
                            request.set_timeout(ATTEMPT_LIMIT);
                            Ok(client.poll_workflow_task_queue(request).await?.into_inner())
                        },
                    )
                    .await?;
                if let Some(task_token) = polled_token(response, &execution)? {
                    return Ok::<_, anyhow::Error>(task_token);
                }
            }
        })
        .await
        .context("the run's first task")??;
        let request = RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token,
            identity: "worker".into(),
            sticky_attributes: sticky.map(|queue| StickyExecutionAttributes {
                worker_task_queue: Some(queue.clone()),
                schedule_to_start_timeout: Some(prost_types::Duration {
                    seconds: STICKY_LIMIT.as_secs() as i64,
                    nanos: 0,
                }),
            }),
            ..Default::default()
        };
        self.call(
            "RespondWorkflowTaskCompleted",
            Target::Execution(work.execution),
            None,
            async |mut client, _| {
                client
                    .respond_workflow_task_completed(request.clone())
                    .await?;
                Ok(())
            },
        )
        .await?;
        Ok(run_id)
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, current binaries and loopback"]
async fn queries_reach_the_worker_of_an_idle_workflow_at_another_node() -> Result<()> {
    Settings::current()?.with_logs(queries_between_nodes).await
}

/// Only a queue's home gives out its tasks, and only a run's owner takes queries for it.
/// So the query of a run whose queue is at home elsewhere goes there, and the answer
/// comes back through whichever node the worker sends it to.
async fn queries_between_nodes(settings: &Settings) -> Result<()> {
    let (mut db, fleet, leases) = new_fleet(settings).await?;
    let nodes: Vec<_> = fleet.nodes.iter().map(|node| node.grpc).collect();
    let mut traffic = Traffic {
        directory: Directory::Store(&mut db),
        restart: &Restart::default(),
        stats: &TrafficStats::default(),
        leases: leases.clone(),
    };
    let mut asked = 0;
    for &owner in &nodes {
        for &home in nodes.iter().filter(|&&home| home != owner) {
            let (Some(id), Some(queue)) = (
                name_at(&leases, owner, execution_shard),
                name_at(&leases, home, queue_shard),
            ) else {
                continue;
            };
            // The worker's own queue is at home at the third node, if that one hosts any.
            let third = nodes
                .iter()
                .copied()
                .find(|&node| node != owner && node != home);
            let through = third.context("a third node")?;
            let (cache, name) = [through, home]
                .into_iter()
                .find_map(|node| Some((node, name_at(&leases, node, queue_shard)?)))
                .context("a home for the worker's own queue")?;
            let mut work = Work {
                execution: execution_shard(&id),
                poll: queue_shard(&queue),
                id,
                queue: queue.clone(),
            };
            let ordinary = QueueHome {
                node: home,
                queue: TaskQueue {
                    name: queue.clone(),
                    ..Default::default()
                },
            };
            let sticky = QueueHome {
                node: cache,
                queue: TaskQueue {
                    name,
                    kind: TaskQueueKind::Sticky as i32,
                    normal_name: queue,
                },
            };

            let run_id = traffic.idle_run(&work, None).await?;
            let execution = WorkflowExecution {
                workflow_id: work.id.clone(),
                run_id,
            };
            let plain = query_through(owner, &execution, &ordinary, through).await?;

            work.id = name_at(&leases, owner, execution_shard).context("another run")?;
            work.execution = execution_shard(&work.id);
            let run_id = traffic.idle_run(&work, Some(&sticky.queue)).await?;
            let execution = WorkflowExecution {
                workflow_id: work.id.clone(),
                run_id,
            };
            let cached = query_through(owner, &execution, &sticky, home).await?;
            // The worker lost its cache: nobody waits at its own queue any more.
            let lost = query_through(owner, &execution, &ordinary, through).await?;
            // From then on the run is known to have no cache.
            let after = query_through(owner, &execution, &ordinary, through).await?;
            println!(
                "run at {owner}, queue at {home}, worker's own queue at {cache}: \
                 {plain:?}, from the cache {cached:?}, without it {lost:?}, then {after:?}"
            );
            for (what, waited) in [("ordinary", plain), ("cached", cached), ("later", after)] {
                ensure!(waited < STICKY_LIMIT, "the {what} query took {waited:?}");
            }
            ensure!(
                (STICKY_LIMIT..STICKY_LIMIT * 3).contains(&lost),
                "the query without a cache took {lost:?}"
            );
            asked += 1;
        }
    }
    ensure!(
        asked > 0,
        "every queue is at home at the node that owns every run"
    );
    println!("{asked} pairs of a run's owner and another node with its queue");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, previous release binaries and loopback"]
async fn previous_nodes_serve_during_preparation_and_restart_afterward() -> Result<()> {
    Settings::load()?.with_logs(previous_nodes).await
}

async fn previous_nodes(settings: &Settings) -> Result<()> {
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut connection = connect(&factory).await?;
    install_previous(&mut connection).await?;
    let mut fleet = Fleet::start(settings).await?;
    let (baseline, restart) = previous_baseline(&mut connection, &fleet).await?;
    let nodes = [
        fleet.nodes[0].grpc,
        fleet.nodes[1].grpc,
        fleet.nodes[2].grpc,
    ];
    let stats = TrafficStats::previous(&nodes);
    // Each node has a client of its own, with its own reader of the leases, so
    // a slow poll on one node doesn't stall the others. A workflow warms one
    // execution shard and one queue of its node, not every route.
    let warm = async |node| {
        let mut db = connect(&factory).await?;
        let mut traffic = Traffic {
            directory: Directory::Store(&mut db),
            leases: baseline.clone(),
            restart: &restart,
            stats: &stats,
        };
        warm_up(&restart, async || traffic.workflow(node).await).await?;
        Ok::<_, anyhow::Error>((node, db))
    };
    let (first, second, third) = tokio::try_join!(warm(nodes[0]), warm(nodes[1]), warm(nodes[2]))?;
    metrics(&fleet, "before").await?;
    let mut watcher = connect(&factory).await?;
    let done = CancellationToken::new();
    let load = async |(node, mut reader): (SocketAddr, PgConnection)| {
        let mut traffic = Traffic {
            directory: Directory::Store(&mut reader),
            restart: &restart,
            leases: baseline.clone(),
            stats: &stats,
        };
        let mut completed = 0;
        while !done.is_cancelled() {
            traffic.workflow(node).await?;
            completed += 1;
            traffic.leases = traffic.directory.read().await?;
        }
        println!("{node} completed {completed} workflows");
        Ok::<_, anyhow::Error>(())
    };
    let upgrade = async {
        let runner = MigrationRunner::embedded();
        let samples = async {
            let mut sample = interval(Duration::from_secs(1));
            loop {
                sample.tick().await;
                metrics(&fleet, "preparing").await?;
            }
        };
        let preparation = prepare_under_starts(
            &stats,
            &baseline,
            nodes,
            start_on,
            async || schema_changed(&mut watcher).await,
            prepare(&runner, &mut connection),
        );
        let (prepared, starts, served) = tokio::select! {
            biased;
            result = preparation => result?,
            error = samples => return error,
        };
        ensure!(!prepared.added.is_empty());
        for statement in prepared.added {
            println!(
                "V{} {} took {:?}",
                statement.version, statement.name, statement.elapsed
            );
        }
        metrics(&fleet, "prepared").await?;
        let prepared_owners = owners(&mut connection).await?;
        ensure!(
            changes(&baseline, &prepared_owners, &[]) == 0,
            "preparation moved shards"
        );
        let mut traffic = Traffic {
            directory: Directory::Store(&mut connection),
            restart: &restart,
            stats: &stats,
            leases: prepared_owners.clone(),
        };
        for start in &starts {
            traffic.replay(&start.id, IDLE_QUEUE, &start.run_id).await?;
        }
        println!(
            "{} runs started beside the preparation are still there",
            starts.len()
        );
        // The restart is another subject, so it is tried before this verdict
        // counts. A cluster costs a quarter of an hour.
        if let Err(error) = &served {
            println!("{error:#}");
        }
        let restarting = fleet.nodes[2].grpc;
        let after = restart
            .replace(&mut connection, &mut fleet, &prepared_owners, &[])
            .await?;
        let mut traffic = Traffic {
            directory: Directory::Store(&mut connection),
            restart: &restart,
            stats: &stats,
            leases: after,
        };
        traffic.info(restarting).await?;
        traffic
            .workflow(restarting)
            .await
            .context("restarted node must serve workflow traffic")?;
        metrics(&fleet, "restarted").await?;
        let final_owners = owners(&mut connection).await?;
        restart.check(&prepared_owners, &final_owners)?;
        served?;
        done.cancel();
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(upgrade, load(first), load(second), load(third))?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, previous release binaries and loopback"]
async fn previous_listener_waiting_at_recording_refuses_the_mark() -> Result<()> {
    Settings::load()?.with_logs(waiting_listener).await
}

async fn waiting_listener(settings: &Settings) -> Result<()> {
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut db = connect(&factory).await?;
    install_previous(&mut db).await?;
    let mut first = Standalone::start(settings)?;
    first.serving().await?;
    let runner = MigrationRunner::embedded();
    // The new acquisition needs the columns. Prepare while 0.9.1
    // serves, then repeat after acquisition to check idempotence.
    prepare(&runner, &mut db).await?;
    let start = std::time::Instant::now();
    let mut waiter = Standalone::start(settings)?;
    waiter.waiting_for_claim().await?;
    let fence: i64 =
        sqlx::query_scalar("SELECT fence_token FROM tokeira_control_lease WHERE claim_name = $1")
            .bind(TOKEIRAD_OWNER)
            .fetch_one(&mut db)
            .await?;
    first.stop().await?;
    let repository = ConnectionControlLeaseRepository::new();
    let owner = format!("tokeirad-{}", Uuid::new_v4());
    let request = ControlLeaseAcquireRequest {
        claim_name: TOKEIRAD_OWNER.into(),
        holder_release: Some(tokeira_build_info::TOKEIRA_VERSION),
        cluster: ControlLeaseClusterIdentity {
            cluster_id: TOKEIRAD_IDENTITY.into(),
            cluster_arn: TOKEIRAD_IDENTITY.into(),
        },
        owner_id: owner.clone(),
        lease_duration: OWNER_LEASE_DURATION,
        admission_margin: OWNER_ADMISSION_MARGIN,
        acquire_deadline: std::time::Instant::now() + Duration::from_secs(30),
    };
    let guard = match repository.acquire(&mut db, &request).await {
        Err(ControlLeaseError::Busy { owner_id, .. }) => anyhow::bail!(
            "claim held by {owner_id} before recording. The waiting listener could take it between release and the test's acquisition. Rerun on a fresh store"
        ),
        result => result?,
    };
    ensure!(
        guard.fence_token() == fence + 1,
        "the waiting listener took the claim between release and the test's acquisition"
    );
    ensure!(
        guard.outcome() == ControlLeaseAcquireOutcome::Clean,
        "the claim expired before recording. The test requires a clean release"
    );
    ensure!(prepare(&runner, &mut db).await?.added.is_empty());
    let proof = OwnershipClaim::from(&guard);
    ensure!(runner.record_prepared(&mut db, Some(&proof)).await?.added > 0);
    let before = owners(&mut db).await?;
    // Leave the real hold to lapse during the old retry window.
    waiter.refused(&owner).await?;
    // after_attempt in node_claim.rs @ v0.9.1 refuses when the next
    // five-second retry would exceed 80 seconds from its first attempt.
    // Time from before spawn bounds that interval from above.
    ensure!(start.elapsed() + Duration::from_secs(5) > Duration::from_secs(80));
    let now: time::OffsetDateTime = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut db)
        .await?;
    ensure!(
        now >= guard.database_expires_at(),
        "the real hold must have expired"
    );
    ensure!(owners(&mut db).await? == before);
    Ok(())
}

/// The runs that 0.9.1 completes before its store is taken over.
const SMALL_STORE: usize = 20;
/// The claim's owner and fence.
type Claim = (Option<String>, i64);

async fn claim(db: &mut PgConnection) -> Result<Claim> {
    timeout(
        SERVICE_LIMIT,
        retry_conflicts(async || {
            sqlx::query_as(
                "SELECT owner_id, fence_token FROM tokeira_control_lease WHERE claim_name = $1",
            )
            .bind(TOKEIRAD_OWNER)
            .fetch_one(&mut *db)
            .await
        }),
    )
    .await
    .context("reading the claim")?
}

/// Wait until another process than `departed` has the claim. Returns its name.
async fn claimed_after(db: &mut PgConnection, departed: &str) -> Result<String> {
    let mut tick = interval(Duration::from_millis(50));
    timeout(RESTART_LIMIT, async {
        loop {
            tick.tick().await;
            if let (Some(owner), _) = claim(db).await?
                && owner != departed
            {
                return Ok(owner);
            }
        }
    })
    .await
    .context("waiting for the claim to change hands")?
}

/// Everything that a process has to own before it may write: the claim and the
/// shards' leases. Each take of one raises its fence or its epoch.
async fn holdings(db: &mut PgConnection) -> Result<(Claim, Owners)> {
    Ok((claim(db).await?, owners(db).await?))
}

/// Wait until the lease of every shard has lapsed. A process of 0.9.1 that runs
/// alone doesn't renew them, and leaves them behind when it stops
/// (`self_assign_dsql_shards` in crates/tokeira-engine/src/lib.rs @ v0.9.1). The
/// next process would wait for the rest of their 30 seconds.
async fn leases_lapsed(db: &mut PgConnection) -> Result<()> {
    let mut tick = interval(Duration::from_secs(1));
    timeout(Duration::from_secs(60), async {
        loop {
            tick.tick().await;
            let live = retry_conflicts(async || {
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM shard_lease WHERE lease_expiry > now()",
                )
                .fetch_one(&mut *db)
                .await
            });
            if live.await? == 0 {
                return Ok(());
            }
        }
    })
    .await
    .context("waiting for the leases of 0.9.1 to lapse")?
}

async fn recorded_version(db: &mut PgConnection) -> Result<u32> {
    let version = retry_conflicts(async || {
        sqlx::query_scalar::<_, i32>("SELECT max(version) FROM schema_version")
            .fetch_one(&mut *db)
            .await
    });
    let version = timeout(SERVICE_LIMIT, version).await;
    Ok(version
        .context("reading the recorded version")??
        .try_into()?)
}

/// A process without a controller answers for every shard itself.
fn every_shard_at(node: SocketAddr) -> Owners {
    let lease = || (Some("alone".to_owned()), 1, Some(node.to_string()));
    (0..SHARDS as u128)
        .map(|shard| (Uuid::from_u128(shard), lease()))
        .collect()
}

/// Ask `node` for a start in each shard until all have been taken, and return
/// when the first and the last were. A process that isn't ready yet may only
/// answer that the client should try again.
async fn each_shard_takes_a_start(node: SocketAddr) -> Result<[Instant; 2]> {
    // They share one connection. A new one for every attempt would use up this
    // machine's ports.
    let channel = Channel::from_shared(format!("http://{node}"))?.connect_lazy();
    let mut starts = JoinSet::new();
    for shard in (0..SHARDS as u32).map(ShardId) {
        let id = std::iter::repeat_with(|| Uuid::new_v4().to_string())
            .find(|id| execution_shard(id) == shard)
            .expect("the names don't end");
        let mut client = Client::new(channel.clone());
        starts.spawn(async move {
            let mut retry = interval(Duration::from_millis(100));
            loop {
                retry.tick().await;
                let start = client.start_workflow_execution(start_request(&id, IDLE_QUEUE));
                let reply = timeout(ATTEMPT_LIMIT, start).await;
                let status = match reply {
                    Ok(Ok(_)) => return Ok(Instant::now()),
                    Ok(Err(status)) => status,
                    Err(_) => continue,
                };
                let again =
                    on_error(&status, false, false) == Step::Retry || lost_connection(&status);
                ensure!(
                    again && conflict_kind(&status).is_none(),
                    "{node} refused a start in shard {}: {status}",
                    shard.0
                );
            }
        });
    }
    let mut taken = Vec::new();
    timeout(RESTART_LIMIT, async {
        while let Some(start) = starts.join_next().await {
            taken.push(start??);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .with_context(|| format!("{} of {SHARDS} shards took a start", taken.len()))??;
    let first = taken.iter().min().context("no shard was asked")?;
    let last = taken.iter().max().context("no shard was asked")?;
    Ok([*first, *last])
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, 0.9.1's binaries, this release's programs and loopback"]
async fn previous_listeners_that_wait_beside_a_takeover_never_get_anything() -> Result<()> {
    Settings::load()?
        .with_logs(takeover_beside_waiting_listeners)
        .await
}

async fn takeover_beside_waiting_listeners(settings: &Settings) -> Result<()> {
    // Look for it before the quarter of an hour that the schema takes.
    let [daemon, _] = built_programs()?;
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut db = connect(&factory).await?;
    install_previous(&mut db).await?;

    let mut old = Standalone::start(settings)?;
    old.serving().await?;
    let restart = Restart::default();
    let stats = TrafficStats::default();
    let through = |node| Traffic {
        directory: Directory::Fixed(every_shard_at(node)),
        leases: every_shard_at(node),
        restart: &restart,
        stats: &stats,
    };
    let mut traffic = through(old.grpc);
    for _ in 0..SMALL_STORE {
        traffic.workflow(old.grpc).await?;
    }
    // Nobody works on this one before the takeover.
    let open = choose_work(old.grpc, &traffic.leases).context("it owns every shard")?;
    let run_id = traffic.start(START, &open.id, &open.queue).await?;
    leases_lapsed(&mut db).await?;
    let ((Some(old_owner), _), old_leases) = holdings(&mut db).await? else {
        anyhow::bail!("0.9.1 serves without the claim");
    };

    let mut next = Standalone::successor(settings, &daemon)?;
    next.says(&format!("waiting for {old_owner} to stop"))
        .await?;
    // Two more of 0.9.1 pass their schema check at the old version and want the
    // same claim. Whoever looks first after the release gets it, and either would
    // be right. They are halted between two looks, so that it is this release.
    let mut stopped_later = Standalone::start(settings)?;
    let mut refused_later = Standalone::start(settings)?;
    tokio::try_join!(
        stopped_later.pause_after_look(),
        refused_later.pause_after_look()
    )?;
    ensure!(recorded_version(&mut db).await? == MINIMUM_SERVED_VERSION);

    let told = Instant::now();
    let ends = async {
        old.stop().await?;
        Ok::<_, anyhow::Error>(told.elapsed())
    };
    let changes_hands = async {
        let owner = claimed_after(&mut db, &old_owner).await?;
        // The successor now builds for about a second before it records its
        // migrations. Both look again at once, so they also meet its claim before
        // that has the expiry that keeps them out for good.
        stopped_later.resume()?;
        refused_later.resume()?;
        let after = told.elapsed();
        let version = recorded_version(&mut db).await?;
        println!("the 0.9.1 processes went on {after:?} after the stop, with V{version} recorded");
        Ok::<_, anyhow::Error>((owner, after))
    };
    let (ended, (owner, claimed), [first, last]) =
        tokio::try_join!(ends, changes_hands, each_shard_takes_a_start(next.grpc))?;
    println!(
        "after 0.9.1 was told to stop: this release had the claim within {claimed:?}, 0.9.1 had \
         ended within {ended:?}, the first shard took a start after {:?}, the last one after {:?}",
        first - told,
        last - told
    );
    let parts = next.says("each shard has been tried once").await?;
    println!("the parts of the gap: {}", mask_log(&parts));

    ensure!(
        next.says("took the DSQL cluster's single-node claim")
            .await?
            .contains(&owner),
        "another process than the successor took the claim"
    );
    let target = MigrationRunner::compatibility_contract().target_version;
    ensure!(recorded_version(&mut db).await? == target);
    let (expires_at, data_version, held): (time::OffsetDateTime, Option<i32>, Option<bool>) =
        sqlx::query_as(
            "SELECT expires_at, data_version, held_until > now()
             FROM tokeira_control_lease WHERE claim_name = $1",
        )
        .bind(TOKEIRAD_OWNER)
        .fetch_one(&mut db)
        .await?;
    ensure!(
        expires_at == FAR_EXPIRY
            && data_version == Some(i32::try_from(DATA_VERSION.0)?)
            && held == Some(true),
        "the claim isn't marked for this release: {expires_at}, {data_version:?}, {held:?}"
    );
    let taken = holdings(&mut db).await?;
    ensure!(taken.0.0.as_ref() == Some(&owner));
    let holders: BTreeSet<_> = taken.1.values().map(|(owner, _, _)| owner).collect();
    ensure!(
        taken.1.len() == SHARDS
            && holders.len() == 1
            && old_leases
                .values()
                .all(|(owner, _, _)| !holders.contains(owner)),
        "the successor doesn't hold every shard"
    );

    let over = CancellationToken::new();
    let mut traffic = through(next.grpc);
    let serves = async {
        let execution = WorkflowExecution {
            workflow_id: open.id.clone(),
            run_id,
        };
        let queue = TaskQueue {
            name: open.queue.clone(),
            ..Default::default()
        };
        traffic.finish(&open, &queue, &execution).await?;
        check_completed(&execution, traffic.describe(&open, &execution).await?)?;
        let mut pace = interval(Duration::from_secs(1));
        let mut runs = 0;
        while !over.is_cancelled() {
            pace.tick().await;
            traffic.workflow(next.grpc).await?;
            runs += 1;
        }
        println!("this release completed {runs} workflows while processes of 0.9.1 waited");
        Ok::<_, anyhow::Error>(())
    };
    let waits = async {
        // Five seconds lie between two looks, so these take at least fifteen.
        stopped_later.looked(4, &owner).await?;
        stopped_later.withdrawn().await?;
        ensure!(
            holdings(&mut db).await? == taken,
            "an owner changed while a process waited and was stopped"
        );
        // This one looks for 80 seconds in all, most of them after the takeover.
        refused_later.looked(4, "2200-01-01").await?;
        refused_later.refused(&owner).await?;
        ensure!(
            holdings(&mut db).await? == taken,
            "an owner changed while a process waited and gave up"
        );
        // One that starts now doesn't come as far as the claim.
        Standalone::start(settings)?.refused_schema().await?;
        ensure!(
            holdings(&mut db).await? == taken,
            "an owner changed while another process started"
        );
        over.cancel();
        Ok(())
    };
    tokio::try_join!(serves, waits)?;
    next.stop().await
}

async fn retry_route(mut check: impl AsyncFnMut() -> Result<()>) -> Result<()> {
    // RefreshBundle reads the lease table on every attempt
    // (crates/tokeira-controller/src/connect_service.rs:135-145 @ v0.9.1).
    // Require a matching answer within the normal service budget.
    let mut tick = interval(Duration::from_millis(250));
    let mut last = None;
    let mut attempts = 0;
    let result = timeout(SERVICE_LIMIT, async {
        loop {
            tick.tick().await;
            attempts += 1;
            match timeout(ATTEMPT_LIMIT, check()).await {
                Ok(Ok(())) => return,
                Ok(Err(error)) => last = Some(error),
                Err(error) => last = Some(error.into()),
            }
        }
    })
    .await;
    match (result, last) {
        (Ok(()), None) => Ok(()),
        // A route that needs this often is worth a look, although it passes.
        (Ok(()), Some(error)) => {
            let error = mask_log(&format!("{error:#}"));
            println!("route right at attempt {attempts}, before that {error}");
            Ok(())
        }
        (Err(_), Some(error)) => Err(error.context(format!("{attempts} attempts"))),
        (Err(error), None) => Err(error.into()),
    }
}

async fn check_routes(fleet: &Fleet, leases: &Owners) -> Result<()> {
    let config = PlacementConfig {
        shard_count: SHARDS as u32,
        bundle_count: SHARDS as u32,
        partition_count: 4,
        hash_version: 1,
    };
    let cache = RoutingCache::new(config);
    for (key, (_, epoch, address)) in leases {
        let shard = ShardId(u32::from_be_bytes(key.as_bytes()[12..].try_into()?));
        retry_route(async || {
            let (endpoint, routed) = refresh_bundle_from_controller(
                &cache,
                format!("http://{}", fleet.controller),
                shard,
            )
            .await?
            .context("missing route for an owned shard")?;
            ensure!(
                routed.0 == *epoch as u64 && address.as_ref() == Some(&endpoint.as_authority())
            );
            Ok(())
        })
        .await
        .with_context(|| format!("no matching route for {shard:?} within {SERVICE_LIMIT:?}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, previous release binaries and loopback"]
async fn previous_fleet_reads_marked_shards_and_standalone_refuses_marked_claims() -> Result<()> {
    Settings::load()?.with_logs(marked_shards).await
}

async fn marked_shards(settings: &Settings) -> Result<()> {
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut db = connect(&factory).await?;
    install_previous(&mut db).await?;
    let mut fleet = Fleet::start(settings).await?;
    let (baseline, restart) = previous_baseline(&mut db, &fleet).await?;
    prepare(&MigrationRunner::embedded(), &mut db).await?;
    let mut protected = Vec::new();
    let version = i32::try_from(DATA_VERSION.0)?;
    // Keep an endpoint on each synthetic owner so the 0.9.1 controller
    // must decode and return both lease forms through RefreshBundle.
    for node in &fleet.nodes[..2] {
        let endpoint = node.grpc.to_string();
        let key = baseline
            .iter()
            .find(|(_, (_, _, ep))| ep.as_ref() == Some(&endpoint))
            .context("serving node must own a shard")?
            .0;
        let owner = Uuid::new_v4().to_string();
        protected.push(*key);
        let result = timeout(
            Duration::from_secs(30),
            retry_conflicts(async || {
                sqlx::query(
                    "UPDATE shard_lease SET owner = $2, epoch = epoch + 1, lease_expiry = $3,
                held_until = now() + INTERVAL '5 minutes', data_version = $4 WHERE shard_id = $1",
                )
                .bind(key)
                .bind(&owner)
                .bind(FAR_EXPIRY)
                .bind(version)
                .execute(&mut db)
                .await
            }),
        )
        .await??;
        ensure!(result.rows_affected() == 1);
    }
    let marked = owners(&mut db).await?;
    check_routes(&fleet, &marked).await?;
    let after = restart
        .replace(&mut db, &mut fleet, &marked, &protected)
        .await?;
    check_routes(&fleet, &after).await?;
    metrics(&fleet, "marked").await?;
    drop(fleet);

    // Isolate the second defence by keeping the previous schema prefix.
    for (name, id) in [(TOKEIRAD_OWNER, TOKEIRAD_IDENTITY), (EMBEDDED_OWNER, "")] {
        sqlx::query("INSERT INTO tokeira_control_lease
            (claim_name, cluster_id, cluster_arn, owner_id, fence_token, expires_at, held_until, data_version)
            VALUES ($1, $2, $2, 'released', 0, $3, $4, $5)")
            .bind(name).bind(id).bind(FAR_EXPIRY).bind(FREE_SINCE).bind(version).execute(&mut db).await?;
    }
    let head: i32 = sqlx::query_scalar("SELECT max(version) FROM schema_version")
        .fetch_one(&mut db)
        .await?;
    ensure!(head as u32 == MINIMUM_SERVED_VERSION);
    let before = owners(&mut db).await?;
    let mut old = Standalone::start(settings)?;
    old.waiting_for_claim().await?;
    old.refused("released").await?;
    ensure!(owners(&mut db).await? == before);
    Ok(())
}

/// The nodes that the controller hears, by their incarnation. It leaves out
/// those that it has lost.
async fn heard(fleet: &Fleet) -> Result<BTreeSet<String>> {
    let config = ClientConfig::new(format!("http://{}", fleet.controller).parse()?);
    let client = PlacementControllerClient::new(HttpClient::plaintext(), config);
    let request = NominateRequest {
        limit: fleet.nodes.len() as u32,
        ..Default::default()
    };
    let answer = client.nominate_scale_in_candidates(request).await?;
    let nodes = answer.into_owned().candidates.into_iter();
    Ok(nodes.map(|node| node.node_id).collect())
}

/// Wait until the controller hears nodes that satisfy `enough`.
async fn until_heard(
    fleet: &Fleet,
    limit: Duration,
    enough: impl Fn(&BTreeSet<String>) -> bool,
) -> Result<BTreeSet<String>> {
    let mut last = BTreeSet::new();
    let mut tick = interval(Duration::from_millis(200));
    timeout(limit, async {
        loop {
            tick.tick().await;
            // A controller that has just started may still refuse the call.
            if let Ok(nodes) = heard(fleet).await {
                last = nodes;
                if enough(&last) {
                    return;
                }
            }
        }
    })
    .await
    .with_context(|| format!("the controller hears only {} nodes", last.len()))?;
    Ok(last)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a new DSQL cluster, DynamoDB rate limiter, 0.9.1's tokeirad, this release's controller and loopback"]
async fn previous_nodes_follow_this_releases_controller() -> Result<()> {
    Settings::under_new_controller()?
        .with_logs(under_new_controller)
        .await
}

async fn under_new_controller(settings: &Settings) -> Result<()> {
    let factory = ConnectionFactory::new(&settings.endpoint, &settings.region)?;
    let mut db = connect(&factory).await?;
    install_previous(&mut db).await?;
    let mut fleet = Fleet::start(settings).await?;
    let leases = settled(&mut db, &fleet, None, |_| false).await?;
    check_routes(&fleet, &leases).await?;
    let count = fleet.nodes.len();
    let nodes = until_heard(&fleet, SERVICE_LIMIT, |nodes| nodes.len() == count).await?;

    let (index, departed) = fleet
        .nodes
        .iter()
        .enumerate()
        .find_map(|(index, node)| Some((index, owner_at(&leases, node.grpc)?.to_owned())))
        .context("a node must own a shard")?;
    let killed = Instant::now();
    fleet.nodes[index].kill();
    let taken = settled(&mut db, &fleet, Some(&departed), |_| false).await?;
    println!(
        "the others own every shard {:?} after the kill",
        killed.elapsed()
    );
    ensure!(killed.elapsed() <= Duration::from_secs(60));
    check_routes(&fleet, &taken).await?;

    let left = &nodes - &BTreeSet::from([departed]);
    let stopped = Instant::now();
    fleet.restart_controller().await?;
    println!("the controller listens again after {:?}", stopped.elapsed());
    until_heard(&fleet, RESTART_LIMIT, |nodes| *nodes == left).await?;
    println!("it hears every node again after {:?}", stopped.elapsed());
    ensure!(
        owners(&mut db).await? == taken,
        "a shard moved while the controller was away"
    );
    check_routes(&fleet, &taken).await
}
