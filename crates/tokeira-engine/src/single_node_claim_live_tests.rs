//! Live checks of the single-node claim a listener-backed distributed node
//! without a controller takes, on an ephemeral Aurora DSQL cluster and the
//! DynamoDB table that coordinates its connections
//! (`docs/testing/dsql-live-suites.md`).
//!
//! The tests are ignored by default and fail when their environment is unset.
//! They run in any order, also after one that failed half way ([`unclaimed`]).
//!
//! Most of them wait for no time to pass. These do:
//! - After a crash the next node waits until the hold has expired, and five
//!   minutes more. `an_expired_claim_keeps_its_five_minutes` takes six minutes
//!   so, and `one_node_without_a_controller_serves_a_cluster` about eight,
//!   because a node there also waits for 80 seconds before it refuses.
//! - `a_successor_takes_over_from_a_running_process` waits for 100 seconds, and
//!   `an_old_process_started_again_leaves_its_successor_alone` for 80.
//! - `a_stopped_start_gives_the_claim_back`,
//!   `a_start_stopped_after_its_claim_releases_it` and
//!   `a_dead_successor_is_replaced_by_the_old_process` wait for 20 to 60 seconds.

use std::{
    pin::pin,
    time::{Duration as StdDuration, Instant},
};

use sqlx::PgConnection;
use time::OffsetDateTime;
use tokeira_config::JwtIssuerConfig;
use tokeira_observability::ReadinessStatus;
use tokeira_proto::workflowservice::{
    GetSystemInfoRequest, workflow_service_client::WorkflowServiceClient,
};
use tokeira_storage::dsql::{
    EXPIRED_TAKEOVER_QUIESCENCE, MINIMUM_SERVED_VERSION, TOKEIRAD_OWNER,
    control_lease_state_for_tests, schema_state_for_tests,
};
use tokeira_types::data_version::DATA_VERSION;
use tokio::{net::TcpStream, sync::watch};

use super::{
    alone::Stage,
    distributed_schema_live_tests::{
        Live, Started, bindable, free_port, remove_claims, set_lease_version, soon_answering,
        stop_node, unclaimed,
    },
    node_claim::{ACQUIRE_WINDOW, Loss, OWNER_PREFIX},
    stand_in::tests::call_until_answered,
    start_order_tests::{WaitingWorkers, start_workflow_in, until_answering},
    *,
};

/// Whether a node's listener accepts and answers `GetSystemInfo`.
async fn serves(addr: SocketAddr) -> bool {
    match WorkflowServiceClient::connect(format!("http://{addr}")).await {
        Ok(mut client) => client
            .get_system_info(GetSystemInfoRequest::default())
            .await
            .is_ok(),
        Err(_) => false,
    }
}

/// A started node, which holds the claim.
struct Node {
    stack: ServerStack,
    storage: NodeStorage,
    grpc: u16,
}

impl Node {
    async fn start(live: &Live) -> Result<Self> {
        let grpc = free_port();
        Self::of(live.start(grpc, free_port()).await?, grpc)
    }

    /// The node that a start on `grpc` returned.
    fn of((stack, _snapshot, storage): Started, grpc: u16) -> Result<Self> {
        let storage = storage
            .filter(|storage| storage.claim.is_some())
            .ok_or_else(|| anyhow!("a node without a controller holds no claim"))?;
        Ok(Self {
            stack,
            storage,
            grpc,
        })
    }

    fn addr(&self) -> SocketAddr {
        self.stack.1
    }

    /// Stop as `tokeirad` does on SIGTERM.
    async fn stop(self) -> Result<()> {
        let stopped = stop_node(self.stack, Some(self.storage)).await;
        stopped.server.and(stopped.claim)
    }

    /// Die without releasing anything: the claim's renewals stop and its gate
    /// admits nothing, then the server and background work stop.
    async fn crash(self) {
        self.storage
            .claim
            .expect("a started node holds the claim")
            .crash();
        self.stack.3.cancel();
        let _ = stop_node(self.stack, None).await;
    }
}

/// One node without a controller serves a DSQL cluster at a time
/// (`single-node-claim` 2.1–2.8):
/// 1. a second node refuses to start while the first serves, and leaves
///    nothing started;
/// 2. after a clean stop, the next node starts at once;
/// 3. after a crash, the next node serves only once the crashed node's hold
///    has expired and the quiescence has passed;
/// 4. a node whose claim another owner takes stops serving and returns an
///    error.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn one_node_without_a_controller_serves_a_cluster() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;

    // 1. A second node refuses, and nothing of it starts.
    let a = Node::start(&live).await.expect("node A starts");
    let state_before = schema_state_for_tests::state(&mut connection)
        .await
        .expect("the schema state reads");
    let claim_before = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .expect("the claim reads")
        .expect("node A's claim exists");
    let a_owner = claim_before
        .owner_id
        .clone()
        .expect("node A holds the claim");
    assert!(a_owner.starts_with(OWNER_PREFIX), "{a_owner}");
    let (grpc, nexus) = (free_port(), free_port());
    let attempted = Instant::now();
    let refusal = match live.start(grpc, nexus).await {
        Err(refusal) => refusal,
        Ok(_) => panic!("node B started while node A served"),
    };
    let tried_for = attempted.elapsed();
    let message = format!("{refusal:#}");
    assert!(
        message.contains("refuses to start")
            && message.contains(&a_owner)
            && message.contains("stop that node first"),
        "the refusal names the holder and what to do: {message}"
    );
    assert!(
        tried_for >= ACQUIRE_WINDOW - StdDuration::from_secs(5)
            && tried_for < ACQUIRE_WINDOW + StdDuration::from_secs(30),
        "node B tries for 80 s before it refuses, not {tried_for:?}"
    );
    assert!(
        bindable(grpc) && bindable(nexus),
        "a refused start binds no listener"
    );
    assert_eq!(
        schema_state_for_tests::state(&mut connection)
            .await
            .expect("the schema state reads"),
        state_before,
        "a refused start changes no ledger row, compatibility record or shard lease"
    );
    let claim_after = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .expect("the claim reads")
        .expect("the claim exists");
    assert_eq!(
        (claim_after.owner_id, claim_after.fence_token),
        (claim_before.owner_id, claim_before.fence_token),
        "a refused start leaves node A's claim with node A"
    );
    assert!(serves(a.addr()).await, "node A still serves");

    // 2. A clean handover: the next node starts at once.
    a.stop()
        .await
        .expect("node A stops cleanly and releases its claim");
    let released = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .expect("the claim reads")
        .expect("the claim exists");
    assert_eq!(released.owner_id, None, "node A released its claim");
    starts_at_once(&live).await;

    // 3. A crash: the next node waits out the hold and the quiescence.
    let a = Node::start(&live).await.expect("node A starts again");
    a.crash().await;
    let crashed_hold = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .expect("the claim reads")
        .expect("the claim exists");
    assert!(
        crashed_hold.owner_id.is_some(),
        "a crashed node leaves its claim held"
    );
    let b = Node::start(&live)
        .await
        .expect("node B starts once the crashed node's hold has expired");
    let serving_at = control_lease_state_for_tests::database_now(&mut connection)
        .await
        .expect("the database's clock reads");
    assert!(
        serving_at >= crashed_hold.expires_at + EXPIRED_TAKEOVER_QUIESCENCE,
        "node B serves only after the crashed hold expired at {} and 5 minutes passed, not at \
         {serving_at}",
        crashed_hold.expires_at
    );
    assert!(serves(b.addr()).await, "node B serves");

    // 4. A lost claim: another owner takes it, and the node stops.
    control_lease_state_for_tests::give_to(
        &mut connection,
        TOKEIRAD_OWNER,
        "tokeirad-elsewhere",
        60_000,
    )
    .await
    .expect("the claim goes to another owner");
    let Node {
        stack: (server_task, _addr, _stop, background_cancel, ..),
        mut storage,
        grpc,
    } = b;
    let claim = storage
        .claim
        .as_mut()
        .expect("a started node holds the claim");
    let loss = tokio::time::timeout(StdDuration::from_secs(45), claim.lost())
        .await
        .expect("node B's next renewal finds another owner");
    assert_eq!(loss, Loss::Fenced);
    tokio::time::timeout(StdDuration::from_secs(60), server_task)
        .await
        .expect("the lost claim drains node B's server")
        .expect("the server task joins")
        .expect("node B's server drains cleanly");
    background_cancel.cancel();
    let error = storage
        .release_claim()
        .await
        .expect_err("node B returns an error for its lost claim");
    storage.close().await;
    assert!(
        format!("{error:#}").contains("lost its hold on the store"),
        "{error:#}"
    );
    assert!(bindable(grpc), "node B stopped serving");
    remove_claims(&mut connection).await;
}

/// Workers that wait for a task don't hold a stop up. Their polls are answered,
/// and the next node finds the claim free within seconds.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_stop_with_waiting_workers_takes_seconds() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let node = Node::start(&live).await.expect("the node starts");
    let workers = WaitingWorkers::at(node.addr(), 10).await;

    let stopping = Instant::now();
    let stopped = tokio::spawn(node.stop());
    while holder(&mut connection).await.is_some() {}
    let free_after = stopping.elapsed();
    stopped
        .await
        .expect("the stop doesn't panic")
        .expect("the node stops cleanly");
    assert!(
        free_after < StdDuration::from_secs(2),
        "the claim was free after {free_after:?}"
    );
    workers.are_answered().await;
    starts_at_once(&live).await;
    remove_claims(&mut connection).await;
}

/// A stop ends every step of a start at once except a statement and the drain
/// before a release, which have limits of their own. No test comes near those.
const PROMPT_END: StdDuration = StdDuration::from_secs(30);

/// The holder of the listeners' claim, and when its hold ends.
async fn holder(connection: &mut PgConnection) -> Option<(String, OffsetDateTime)> {
    let claim = control_lease_state_for_tests::claim(connection, TOKEIRAD_OWNER)
        .await
        .expect("the claim reads")?;
    Some((claim.owner_id?, claim.expires_at))
}

/// Wait until a node that has the claim gets each of its shards at the first try.
///
/// It does if the one before it has stopped in order, however short a time that
/// one has run. A shard whose lease was left behind answers nothing until that
/// has expired, after up to 30 seconds.
async fn gets_each_shard_at_once(start: &AloneStart, shards: u32) {
    tokio::time::timeout(PROMPT_END, start.every_shard_tried())
        .await
        .expect("each shard is tried");
    each_shard_answers(&start.watch(), shards);
}

/// The same for a node whose first tries are over.
fn each_shard_answers(stage: &watch::Receiver<Stage>, shards: u32) {
    let stage = stage.borrow();
    assert_eq!(stage.answering(), shards as usize, "{:?}", *stage);
}

/// Start a node, which must serve with each of its shards soon, and stop it again.
async fn starts_at_once(live: &Live) {
    let attempted = Instant::now();
    let (start, grpc) = (AloneStart::default(), free_port());
    let started = live
        .start_as(&start, grpc, live.config(free_port()))
        .await
        .expect("the next node starts");
    let node = Node::of(started, grpc).expect("a node without a controller holds the claim");
    gets_each_shard_at_once(&start, live.shard_count()).await;
    assert!(
        attempted.elapsed() < StdDuration::from_secs(60),
        "it starts at once, not after {:?}",
        attempted.elapsed()
    );
    assert!(serves(node.addr()).await, "it serves");
    node.stop().await.expect("it stops cleanly");
}

/// Put the store back to where an earlier release has served it: none of this
/// release's migrations is recorded, and nobody holds a claim.
async fn as_the_earlier_release_left_it(live: &Live, connection: &mut PgConnection) {
    // It leaves the shard leases by which a store counts as one that has
    // served. A store without any is brought to the target in another way.
    starts_at_once(live).await;
    remove_claims(connection).await;
    schema_state_for_tests::forget_versions_from(connection, MINIMUM_SERVED_VERSION + 1)
        .await
        .expect("this release's migrations are forgotten");
}

/// Start a node with `config` and stop it once `reached` returns. The stop must
/// end the start soon, and no listener may be left. Returns the step that it
/// ended. What `reached` returns is dropped only then.
async fn stop_a_start<T>(
    live: &Live,
    config: TokeiraConfig,
    reached: impl AsyncFnOnce(&AloneStart) -> T,
) -> &'static str {
    let start = AloneStart::default();
    let grpc = free_port();
    let nexus = &config.policy.nexus_completion.http_addr;
    let nexus: SocketAddr = nexus.parse().expect("the address of the test's own config");
    let mut starting = pin!(live.start_as(&start, grpc, config));
    let _kept = tokio::select! {
        ended = &mut starting => panic!("the start ended by itself: {:?}", ended.err()),
        kept = reached(&start) => kept,
    };
    start.stop().cancel();
    let stopped = Instant::now();
    let error = starting.await.expect_err("the stop ends the start");
    assert!(stopped.elapsed() < PROMPT_END, "{:?}", stopped.elapsed());
    assert!(
        bindable(grpc) && bindable(nexus.port()),
        "it leaves no listener"
    );
    match error.downcast_ref::<StoppedDuringStart>() {
        Some(stopped) => stopped.step,
        None => panic!("{error:#}"),
    }
}

/// Where a node fetches the keys of an issuer of tokens. It does so while it
/// builds its engine: after it has its claim, and before it records this
/// release's migrations. It has no time limit for that, so it stays there for as
/// long as this doesn't answer.
struct KeyServer(TcpListener);

impl KeyServer {
    async fn new() -> Self {
        let any = ("127.0.0.1", 0);
        Self(TcpListener::bind(any).await.expect("a free loopback port"))
    }

    /// The configuration of a node that needs these keys. `GetSystemInfo` needs no
    /// token all the same.
    fn config(&self, live: &Live) -> TokeiraConfig {
        let keys = self.0.local_addr().expect("a bound address");
        let mut config = live.config(free_port());
        let authorization = config.policy.authorization.get_or_insert_default();
        authorization.jwt.issuers.push(JwtIssuerConfig {
            name: "slow".into(),
            issuer: "https://issuer.invalid".into(),
            jwks_uri: format!("http://{keys}/keys"),
            ..Default::default()
        });
        config.validate().expect("a valid configuration");
        config
    }

    /// Return once a node asks for the keys. It goes on without any once this and
    /// what it returns have been dropped.
    async fn asked(&self) -> TcpStream {
        let (asking, _) = self.0.accept().await.expect("the node connects");
        asking
    }
}

/// An embedded engine as far as the cluster sees it: a holder of its claim.
struct OtherEngine {
    claims: ConnectionControlLeaseRepository,
    held: ControlLeaseGuard,
}

impl OtherEngine {
    async fn starts(connection: &mut PgConnection, owner: &str) -> Self {
        let claims = ConnectionControlLeaseRepository::new();
        let request = ControlLeaseAcquireRequest {
            claim_name: EMBEDDED_OWNER.to_owned(),
            holder_release: Some(tokeira_build_info::TOKEIRA_VERSION),
            cluster: node_claim::cluster_identity(),
            owner_id: owner.to_owned(),
            lease_duration: time::Duration::minutes(10),
            admission_margin: OWNER_ADMISSION_MARGIN,
            acquire_deadline: Instant::now() + StdDuration::from_secs(30),
        };
        let held = claims.acquire(connection, &request).await;
        let held = held.expect("an engine takes its claim");
        Self { claims, held }
    }

    async fn stops(self, connection: &mut PgConnection) {
        let gate = OwnershipAdmissionGate::for_guard(&self.held);
        self.claims
            .release(connection, &self.held, &gate)
            .await
            .expect("the engine gives its claim back");
    }

    /// One of 0.9.1 looks only at its own claim, so it can start beside a node
    /// that has the other. An engine must have held the claim before.
    async fn starts_beside_a_node(connection: &mut PgConnection, owner: &str) {
        let minutes = 10 * 60_000;
        control_lease_state_for_tests::give_to(connection, EMBEDDED_OWNER, owner, minutes)
            .await
            .expect("an engine takes its claim");
    }
}

/// A node that is stopped while it prepares the schema for this release, which
/// it does before it takes any claim, notes the step under way and frees the
/// lease on the preparation. The next one goes on with the rest at once. That
/// lease would otherwise keep it waiting for six minutes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_start_stopped_while_it_prepares_the_schema_frees_it() {
    const PREPARATION: &str = "schema-prepare";
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    as_the_earlier_release_left_it(&live, &mut connection).await;
    control_lease_state_for_tests::remove(&mut connection, PREPARATION)
        .await
        .expect("the lease is removed");

    let step = stop_a_start(&live, live.config(free_port()), async |_: &AloneStart| {
        while !control_lease_state_for_tests::claim(&mut connection, PREPARATION)
            .await
            .expect("the lease reads")
            .is_some_and(|lease| lease.owner_id.is_some())
        {}
    })
    .await;
    assert_eq!(step, PREPARING_SCHEMA);
    let lease = control_lease_state_for_tests::claim(&mut connection, PREPARATION)
        .await
        .expect("the lease reads")
        .expect("the start has taken it");
    assert_eq!(lease.owner_id, None, "the lease is free");
    let prepared = schema_state_for_tests::observe(&mut connection)
        .await
        .expect("the schema state reads")
        .prepared_migrations
        .len();
    let every = MigrationRunner::compatibility_contract().target_version - MINIMUM_SERVED_VERSION;
    assert!(
        prepared < usize::try_from(every).expect("a small number"),
        "the stop came after the last step"
    );

    starts_at_once(&live).await;
    schema_state_for_tests::bring_to_target(&mut connection, live.shard_count())
        .await
        .expect("the schema returns to the target");
    remove_claims(&mut connection).await;
}

/// A node that is stopped while it waits for the claim leaves the claim with
/// its holder. Once the holder has stopped as well, the next one starts without
/// waiting for any hold to expire.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_stopped_start_gives_the_claim_back() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let a = Node::start(&live).await.expect("node A starts");
    let (a_owner, _) = holder(&mut connection).await.expect("node A's claim");

    let start = AloneStart::default();
    let (grpc, nexus) = (free_port(), free_port());
    let mut starting = pin!(live.start_as(&start, grpc, live.config(nexus)));
    let ended = tokio::time::timeout(StdDuration::from_secs(20), &mut starting).await;
    assert!(ended.is_err(), "node B waits for node A's claim");
    let waits_for_a = Stage::WaitsForHolder {
        claim: TOKEIRAD_OWNER,
        owner: a_owner.clone(),
    };
    assert_eq!(*start.watch().borrow(), waits_for_a);
    start.stop().cancel();
    let stopped = Instant::now();
    let error = starting.await.expect_err("the stop ends node B's start");
    assert!(stopped.elapsed() < PROMPT_END, "{:?}", stopped.elapsed());
    let step = "taking the cluster's single-node claim";
    assert_eq!(
        error.downcast_ref::<StoppedDuringStart>(),
        Some(&StoppedDuringStart { step }),
        "{error:#}"
    );
    assert!(
        bindable(grpc) && bindable(nexus),
        "node B binds no listener"
    );
    let (owner, _) = holder(&mut connection).await.expect("a held claim");
    assert_eq!(owner, a_owner, "the claim stays with node A");
    assert!(serves(a.addr()).await, "node A still serves");

    a.stop().await.expect("node A stops cleanly");
    starts_at_once(&live).await;
    remove_claims(&mut connection).await;
}

/// Start a node with `config` that waits until nobody holds a claim. It then
/// gets each shard at once.
async fn start_successor(
    live: &Live,
    start: &AloneStart,
    mut config: TokeiraConfig,
) -> Result<Node> {
    config.runtime.successor = true;
    let grpc = free_port();
    let node = Node::of(live.start_as(start, grpc, config).await?, grpc)?;
    gets_each_shard_at_once(start, live.shard_count()).await;
    Ok(node)
}

/// Return once `start` waits for `owner`, which holds `claim`.
async fn waits_for(start: &AloneStart, claim: &'static str, owner: &str) {
    let owner = owner.to_owned();
    let expected = Stage::WaitsForHolder { claim, owner };
    let mut stage = start.watch();
    let reached = stage.wait_for(|now| *now == expected);
    tokio::time::timeout(PROMPT_END, reached)
        .await
        .expect("it waits soon")
        .expect("the start goes on");
}

/// The last migration that the store's ledger names.
async fn last_recorded(connection: &mut PgConnection) -> Option<u32> {
    let state = schema_state_for_tests::observe(connection)
        .await
        .expect("the schema state reads");
    let recorded = state.applied_migrations.iter();
    recorded.map(|migration| migration.version).max()
}

/// A successor prepares itself beside a node that serves, waits for longer than
/// other nodes do, and serves at once when that node has stopped. The workers of
/// that node don't hold it up.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_successor_takes_over_from_a_running_process() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let a = Node::start(&live).await.expect("node A starts");
    let (a_owner, _) = holder(&mut connection).await.expect("node A's claim");
    // As if node A were of the earlier release, which knows none of them.
    schema_state_for_tests::forget_versions_from(&mut connection, MINIMUM_SERVED_VERSION + 1)
        .await
        .expect("this release's migrations are forgotten");

    let start = AloneStart::default();
    let config = live.config(free_port());
    let mut starting = pin!(start_successor(&live, &start, config));
    let longer = ACQUIRE_WINDOW + StdDuration::from_secs(20);
    let ended = tokio::time::timeout(longer, &mut starting).await;
    assert!(ended.is_err(), "the successor waits for node A");
    waits_for(&start, TOKEIRAD_OWNER, &a_owner).await;
    assert!(serves(a.addr()).await, "node A still serves");
    let recorded = last_recorded(&mut connection).await;
    assert_eq!(recorded, Some(MINIMUM_SERVED_VERSION));

    let workers = WaitingWorkers::at(a.addr(), 10).await;
    let stopping = Instant::now();
    let changes_hands = async {
        loop {
            if let Some((owner, _)) = holder(&mut connection).await
                && owner != a_owner
            {
                return stopping.elapsed();
            }
        }
    };
    let (stopped, successor, changed_after) = tokio::join!(a.stop(), starting, changes_hands);
    stopped.expect("node A stops cleanly");
    assert!(
        changed_after < StdDuration::from_secs(3),
        "the successor had the claim after {changed_after:?}"
    );
    workers.are_answered().await;
    let successor = successor.expect("the successor starts");
    let noticed = start.noticed_ms().expect("it has seen node A");
    assert!(noticed < 1_000, "it noticed after {noticed} ms");
    assert!(serves(successor.addr()).await, "the successor serves");
    let target = MigrationRunner::compatibility_contract().target_version;
    assert_eq!(last_recorded(&mut connection).await, Some(target));
    successor.stop().await.expect("the successor stops cleanly");
    remove_claims(&mut connection).await;
}

/// A client that connects anew for each call finds somebody at the successor's
/// address from the moment it listens. It is told to try again until the
/// successor serves, which it does after the node before it has stopped.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn clients_see_no_refused_connection_from_a_successor() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let a = Node::start(&live).await.expect("node A starts");
    let (a_owner, _) = holder(&mut connection).await.expect("node A's claim");

    let start = AloneStart::default();
    let refused = Arc::new(tokio::sync::Notify::new());
    let clients = async {
        waits_for(&start, TOKEIRAD_OWNER, &a_owner).await;
        let addr = start.stand_in().expect("it listens").addr();
        let often = StdDuration::from_millis(50);
        call_until_answered(addr, often, Arc::clone(&refused)).await
    };
    let node_a = async {
        refused.notified().await;
        a.stop().await.expect("node A stops cleanly");
    };
    // Node A has run for a few seconds only, so its leases haven't expired. The
    // successor gets the shards at once all the same.
    let starting = start_successor(&live, &start, live.config(free_port()));
    let (successor, calls, ()) = tokio::join!(starting, clients, node_a);
    let successor = successor.expect("the successor starts");
    assert!(calls.refused > 0, "{calls:?}");
    successor.stop().await.expect("the successor stops cleanly");
    remove_claims(&mut connection).await;
}

/// An embedded engine keeps a successor waiting as well. One of 0.9.1 looks only
/// at its own claim, so it can come while the successor builds. The successor
/// then gives its claim back and waits again.
///
/// It finds that engine when it records this release's migrations. Once they are
/// recorded, no 0.9.1 can start any more, and a start doesn't look there again. So
/// the test needs a store on which they are prepared and not recorded.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_successor_waits_for_an_embedded_engine_too() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    as_the_earlier_release_left_it(&live, &mut connection).await;
    // The successor would do this itself, and wait for the engine only then.
    MigrationRunner::embedded()
        .prepare(&mut connection)
        .await
        .expect("the schema is prepared");
    let recorded = last_recorded(&mut connection).await;
    assert_eq!(recorded, Some(MINIMUM_SERVED_VERSION));
    let first = OtherEngine::starts(&mut connection, "engine-first").await;

    let start = AloneStart::default();
    let keys = KeyServer::new().await;
    let mut starting = pin!(start_successor(&live, &start, keys.config(&live)));
    let engines = async {
        waits_for(&start, EMBEDDED_OWNER, "engine-first").await;
        first.stops(&mut connection).await;
        let asking = keys.asked().await;
        let held = holder(&mut connection).await;
        assert!(held.is_some(), "the successor builds with its claim");
        OtherEngine::starts_beside_a_node(&mut connection, "engine-second").await;
        // Its next build asks again, and finds nobody.
        drop((asking, keys));
        waits_for(&start, EMBEDDED_OWNER, "engine-second").await;
        assert_eq!(holder(&mut connection).await, None, "its claim is free");
        control_lease_state_for_tests::remove(&mut connection, EMBEDDED_OWNER)
            .await
            .expect("the second engine stops");
    };
    tokio::select! {
        ended = &mut starting => panic!("it didn't wait: {:?}", ended.err()),
        () = engines => {}
    }
    let successor = starting.await.expect("the successor starts");
    assert!(serves(successor.addr()).await, "the successor serves");
    let target = MigrationRunner::compatibility_contract().target_version;
    assert_eq!(last_recorded(&mut connection).await, Some(target));
    successor.stop().await.expect("the successor stops cleanly");
    remove_claims(&mut connection).await;
}

/// Being a successor shortens nothing after a crash: the last transactions of
/// the crashed node may still commit.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn an_expired_claim_keeps_its_five_minutes() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let a = Node::start(&live).await.expect("node A starts");
    a.crash().await;
    let (_, expires_at) = holder(&mut connection)
        .await
        .expect("a crashed node leaves its claim held");
    let start = AloneStart::default();
    let successor = start_successor(&live, &start, live.config(free_port()))
        .await
        .expect("the successor starts");
    let serving_at = control_lease_state_for_tests::database_now(&mut connection)
        .await
        .expect("the database's clock reads");
    let earliest = expires_at + EXPIRED_TAKEOVER_QUIESCENCE;
    assert!(serving_at >= earliest, "{serving_at} is before {earliest}");
    successor.stop().await.expect("the successor stops cleanly");
    remove_claims(&mut connection).await;
}

/// A shard that a node can't take costs the others nothing, and answers soon
/// after it can be taken.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn each_shard_answers_before_the_last_one() {
    const LAST: ShardId = ShardId(7);
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    // It leaves a lease of each shard.
    starts_at_once(&live).await;
    let shards = live.shard_count();
    let leases = schema_state_for_tests::shard_leases(&mut connection)
        .await
        .expect("the leases read");
    assert_eq!(leases.len(), shards as usize);
    let (row, ..) = leases[LAST.0 as usize];
    set_lease_version(&mut connection, row, DATA_VERSION.0 + 1).await;

    let (start, grpc) = (AloneStart::default(), free_port());
    let started = live
        .start_as(&start, grpc, live.config(free_port()))
        .await
        .expect("the node starts");
    let node = Node::of(started, grpc).expect("a node without a controller holds the claim");
    soon_answering(&start, shards - 1).await;
    let mut client = WorkflowServiceClient::connect(format!("http://{}", node.addr()))
        .await
        .expect("the node's listener accepts");
    for shard in (0..shards).map(ShardId) {
        let started = start_workflow_in(&mut client, shard, shards).await;
        if shard == LAST {
            let refused = started.expect_err("its lease can't be taken");
            assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
        } else {
            started.unwrap_or_else(|status| panic!("shard {}: {status}", shard.0));
        }
    }

    set_lease_version(&mut connection, row, DATA_VERSION.0).await;
    tokio::time::timeout(
        alone::SHARD_RETRY_INTERVAL + PROMPT_END,
        until_answering(&start, shards),
    )
    .await
    .expect("the next try takes it");
    start_workflow_in(&mut client, LAST, shards)
        .await
        .expect("the last shard answers");
    node.stop().await.expect("it stops cleanly");
    remove_claims(&mut connection).await;
}

/// A node that is stopped after it has taken the claim, and before it records
/// this release's migrations, frees the claim and changes nothing that keeps
/// the earlier release off the store.
///
/// The node builds for as long as it gets no keys. The first stop comes then. The
/// second node gets them once an embedded engine has come beside it, which keeps
/// it from the recording. It waits for that engine and goes on renewing its own
/// claim, and the stop comes after a renewal.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_start_stopped_after_its_claim_releases_it() {
    const ELSEWHERE: &str = "engine-elsewhere";
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    as_the_earlier_release_left_it(&live, &mut connection).await;
    // An engine that already held a claim would end the start before the node had
    // its own. This one only leaves the row that the later one takes.
    let engine = OtherEngine::starts(&mut connection, ELSEWHERE).await;
    engine.stops(&mut connection).await;
    let before = schema_state_for_tests::state(&mut connection)
        .await
        .expect("the schema state reads");

    for waits_for_an_engine in [false, true] {
        let keys = KeyServer::new().await;
        let step = stop_a_start(&live, keys.config(&live), async |start: &AloneStart| {
            let asking = keys.asked().await;
            let held = holder(&mut connection).await;
            let (_, first_hold) = held.expect("the node builds with its claim");
            if !waits_for_an_engine {
                return Some(asking);
            }
            OtherEngine::starts_beside_a_node(&mut connection, ELSEWHERE).await;
            drop((asking, keys));
            waits_for(start, EMBEDDED_OWNER, ELSEWHERE).await;
            while holder(&mut connection).await.expect("it keeps its claim").1 == first_hold {}
            waits_for(start, EMBEDDED_OWNER, ELSEWHERE).await;
            None
        })
        .await;
        // The second stop can also come during a look at the engine's claim.
        if !waits_for_an_engine {
            assert_eq!(step, start_stop::BUILDING);
        }

        assert_eq!(holder(&mut connection).await, None, "the claim is free");
        let after = schema_state_for_tests::state(&mut connection)
            .await
            .expect("the schema state reads");
        assert_eq!(
            after.observation.applied_migrations,
            before.observation.applied_migrations
        );
        assert_eq!(
            after.observation.compatibility,
            before.observation.compatibility
        );
        assert_eq!(after.shard_leases, before.shard_leases);
        // The earlier release takes a claim whose row says that it has expired,
        // which is what a mark of this release's never says.
        let kept_out: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tokeira_control_lease WHERE data_version IS NOT NULL \
             OR (claim_name = $1 AND expires_at > now())",
        )
        .bind(TOKEIRAD_OWNER)
        .fetch_one(&mut connection)
        .await
        .expect("the claims read");
        assert_eq!(kept_out, 0, "the earlier release can still start");
    }

    remove_claims(&mut connection).await;
    starts_at_once(&live).await;
    schema_state_for_tests::bring_to_target(&mut connection, live.shard_count())
        .await
        .expect("the schema returns to the target");
    remove_claims(&mut connection).await;
}

/// A standalone server driven through the daemon's signal token. Both
/// releases use the same binary so the test can isolate the release comparison.
struct Process {
    addr: SocketAddr,
    config: Arc<TokeiraConfig>,
    release: &'static str,
    owner: String,
    stop: CancellationToken,
    ready: observability::TokeiradReadiness,
    /// How far its first start has come. The start itself isn't here: it would
    /// keep the address open after the process has handed over.
    stage: watch::Receiver<Stage>,
    shards: u32,
    listening: oneshot::Receiver<SocketAddr>,
    task: JoinHandle<Result<()>>,
}

impl Process {
    fn launch(live: &Live, release: &'static str, successor: bool) -> Self {
        let mut config = live.config(free_port());
        config.runtime.successor = successor;
        let addr = SocketAddr::from(([127, 0, 0, 1], free_port()));
        Self::run(addr, Arc::new(config), release)
    }

    fn run(addr: SocketAddr, config: Arc<TokeiraConfig>, release: &'static str) -> Self {
        let mut start = AloneStart::default();
        start.release = release;
        let owner = start.owner().to_owned();
        let stop = start.stop().clone();
        let stage = start.watch();
        let ready = observability::TokeiradReadiness::new();
        let (send, listening) = oneshot::channel();
        let task = tokio::spawn({
            let (config, stop, ready) = (Arc::clone(&config), stop.clone(), ready.clone());
            async move {
                let serving = serve_process(
                    addr,
                    config,
                    ChasmExtensions::default(),
                    start,
                    &ready,
                    Some(send),
                );
                start_stop::telling_a_stop(&ready, &stop, serving).await
            }
        });
        Self {
            addr,
            shards: config.infrastructure.placement.shard_count,
            config,
            release,
            owner,
            stop,
            ready,
            stage,
            listening,
            task,
        }
    }

    /// End the process, and start it again as a supervisor does: the same release
    /// with the same settings at the same address.
    async fn end_and_start_again(self) -> Self {
        let (addr, config, release) = (self.addr, Arc::clone(&self.config), self.release);
        self.end().await;
        Self::run(addr, config, release)
    }

    /// Wait until its first start is over. By then each shard has been tried once,
    /// and it has got them all.
    async fn serving(&mut self) {
        let bound = tokio::time::timeout(ACQUIRE_WINDOW, &mut self.listening)
            .await
            .expect("the server starts within the acquisition window")
            .expect("the process reports its address");
        assert_eq!(bound, self.addr);
        each_shard_answers(&self.stage, self.shards);
        assert!(serves(bound).await);
    }

    async fn handed_over_to(&self, next: &Self) {
        let message = format!("handed over to {}", next.owner);
        tokio::time::timeout(ACQUIRE_WINDOW, async {
            loop {
                let checks = self.ready.registry.check_all().await;
                if checks
                    .iter()
                    .any(|check| check.message.as_ref() == Some(&message))
                {
                    return;
                }
                assert!(!self.task.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the older server sees the request");
    }

    async fn end(self) {
        self.stop.cancel();
        tokio::time::timeout(PROMPT_END, self.task)
            .await
            .expect("the process ends promptly")
            .expect("the serving task joins")
            .expect("the process stops cleanly");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_server_hands_over_to_a_later_release() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let mut old = Process::launch(&live, "1.32.0", false);
    old.serving().await;
    let mut next = Process::launch(&live, "1.33.0", true);
    old.handed_over_to(&next).await;
    next.serving().await;
    assert_eq!(holder(&mut connection).await.unwrap().0, next.owner);
    assert!(!serves(old.addr).await);
    assert!(!old.task.is_finished());
    old.end().await;
    assert!(serves(next.addr).await);
    next.end().await;
    remove_claims(&mut connection).await;
}

/// A supervisor starts the old process again after its successor has taken over.
/// The old release doesn't ask a later one for the claim. Without the setting for
/// a successor it gives up after its 80 seconds, and with it goes on waiting.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn an_old_process_started_again_leaves_its_successor_alone() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let mut old = Process::launch(&live, "1.32.0", false);
    old.serving().await;
    let mut next = Process::launch(&live, "1.33.0", true);
    old.handed_over_to(&next).await;
    next.serving().await;
    let claim = async |connection: &mut PgConnection| {
        let claim = control_lease_state_for_tests::claim(connection, TOKEIRAD_OWNER).await;
        claim.expect("the claim reads").expect("a claim")
    };
    let before = claim(&mut connection).await;
    assert_eq!(before.owner_id.as_ref(), Some(&next.owner));
    let takes = async |connection: &mut PgConnection| {
        let leases = schema_state_for_tests::shard_leases(connection).await;
        let leases = leases.expect("the leases read").into_iter();
        // Their expiry moves on with each renewal.
        leases
            .map(|(shard, owner, epoch, _)| (shard, owner, epoch))
            .collect::<Vec<_>>()
    };
    let leases = takes(&mut connection).await;

    let again = old.end_and_start_again().await;
    let mut waiting = Process::launch(&live, "1.32.0", true);
    let waits = Stage::WaitsForHolder {
        claim: TOKEIRAD_OWNER,
        owner: next.owner.clone(),
    };
    tokio::time::timeout(ACQUIRE_WINDOW, waiting.stage.wait_for(|at| *at == waits))
        .await
        .expect("it waits soon")
        .expect("its start goes on");

    let mut client = WorkflowServiceClient::connect(format!("http://{}", next.addr))
        .await
        .expect("the successor accepts");
    let mut pace = tokio::time::interval(StdDuration::from_millis(250));
    let given_up = async {
        for shard in (0..next.shards).cycle().map(ShardId) {
            pace.tick().await;
            let started = start_workflow_in(&mut client, shard, next.shards).await;
            started.unwrap_or_else(|status| panic!("shard {}: {status}", shard.0));
            assert!(!serves(again.addr).await && !serves(waiting.addr).await);
            if again.task.is_finished() {
                break;
            }
        }
    };
    tokio::time::timeout(ACQUIRE_WINDOW + PROMPT_END, given_up)
        .await
        .expect("the process that isn't a successor gives up");
    let refusal = again.task.await.expect("the serving task joins");
    let refusal = format!("{:#}", refusal.expect_err("the claim is held"));
    assert!(
        refusal.contains("refuses to start") && refusal.contains(&next.owner),
        "{refusal}"
    );
    assert_eq!(*waiting.stage.borrow(), waits);
    assert!(!waiting.task.is_finished());

    let after = claim(&mut connection).await;
    assert_eq!(
        (after.owner_id, after.fence_token),
        (before.owner_id, before.fence_token)
    );
    assert!(after.expires_at > before.expires_at, "it renews its claim");
    assert_eq!(takes(&mut connection).await, leases);
    let asked: Option<String> = sqlx::query_scalar(
        "SELECT handover_requested_by FROM tokeira_control_lease WHERE claim_name = $1",
    )
    .bind(TOKEIRAD_OWNER)
    .fetch_one(&mut connection)
    .await
    .expect("the request reads");
    assert_eq!(asked, None);
    let checks = next.ready.registry.check_all().await;
    assert!(
        checks
            .iter()
            .all(|check| check.status == ReadinessStatus::Ready),
        "{checks:?}"
    );

    waiting.end().await;
    assert!(serves(next.addr).await);
    next.end().await;
    remove_claims(&mut connection).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_dead_successor_is_replaced_by_the_old_process() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let mut old = Process::launch(&live, "1.32.0", false);
    old.serving().await;
    let before = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .unwrap()
        .unwrap();
    // Keep a call in the drain so the successor can leave after its request
    // has counted, but before it can take the claim.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", old.addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let call = membership_stop_tests::OpenCall::on(channel).await;
    let next = Process::launch(&live, "1.33.0", true);
    old.handed_over_to(&next).await;
    next.end().await;
    call.answer.await.unwrap().unwrap_err();
    tokio::time::timeout(ACQUIRE_WINDOW, async {
        loop {
            let checks = old.ready.registry.check_all().await;
            // It calls itself ready once it has tried each shard, and says how many
            // answer until all of them do. The call has used up the time in which it
            // could have given its leases back, so it may have to wait for their end.
            if checks.iter().all(|check| {
                let message = check.message.as_deref().unwrap_or_default();
                check.status == ReadinessStatus::Ready && !message.contains("shards answer")
            }) {
                break;
            }
            assert!(!old.task.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the original server recovers");
    let after = control_lease_state_for_tests::claim(&mut connection, TOKEIRAD_OWNER)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.owner_id, before.owner_id);
    assert!(after.fence_token > before.fence_token);
    assert!(serves(old.addr).await);
    old.end().await;
    remove_claims(&mut connection).await;
}
