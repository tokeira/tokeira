//! A node that lives through the end of an upgrade changes over to the forms of
//! its own release within seconds, and never before that end.

use tokeira_proto::{
    operatorservice::operator_service_client::OperatorServiceClient,
    public::temporal::api::deployment::v1 as deployment,
    workflowservice::{self as api, workflow_service_client::WorkflowServiceClient},
};
use tokeira_storage::{
    BuildId, DeploymentCasResult, DeploymentKey, DeploymentName, DeploymentTaskQueueType,
    FinishWrite, NamespaceRepository, NamespaceState, StoredNamespace, UpgradeNotFinished,
    VersionTaskQueue, WorkerDeploymentRepository,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, NamespaceId};
use tokio::time::{Instant, advance, sleep, sleep_until, timeout};
use tonic::{Code, Status};

use super::*;
use crate::namespace_tests::{attribute_removal, delayed_activity, deprecation, paid_attribute};

const FIVE_SECONDS: Duration = Duration::from_secs(5);

/// How the store answers one read of the upgrade.
#[derive(Clone, Copy, Debug)]
enum Reply {
    /// So long after it has taken its snapshot.
    After(Duration),
    Fails,
}

const AT_ONCE: Reply = Reply::After(Duration::ZERO);
const HANGS: Reply = Reply::After(Duration::from_secs(3600));

/// One read of a node. The store takes its snapshot when the read begins, so
/// what happens during the read is only in the next one.
#[derive(Clone, Copy, Debug)]
struct Seen {
    begun: Instant,
    /// `None` for a read that has failed or was given up.
    ended: Option<Instant>,
    finished: bool,
}

/// One node's way to the store. After the planned replies every read is
/// answered at once.
struct Line {
    store: InMemoryStore,
    replies: Mutex<VecDeque<Reply>>,
    reads: watch::Sender<Vec<Seen>>,
}

impl Line {
    /// Wait until the node has begun so many reads.
    async fn begun(&self, reads: usize) {
        let mut seen = self.reads.subscribe();
        let begun = seen.wait_for(|seen| seen.len() >= reads);
        drop(begun.await.expect("the store is there"));
    }
}

#[async_trait]
impl ControlRepository for Line {
    async fn placement_claim(&self) -> Result<Option<ClaimHolder>> {
        self.store.placement_claim().await
    }

    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        let rows = self.store.upgrade_rows().await?;
        let read = self.reads.borrow().len();
        self.reads.send_modify(|reads| {
            reads.push(Seen {
                begun: Instant::now(),
                ended: None,
                finished: rows.finished,
            });
        });
        let reply = self.replies.lock().unwrap().pop_front();
        match reply.unwrap_or(AT_ONCE) {
            Reply::After(delay) => sleep(delay).await,
            Reply::Fails => bail!("the store is away"),
        }
        self.reads
            .send_modify(|reads| reads[read].ended = Some(Instant::now()));
        Ok(rows)
    }

    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        unreachable!("a node only reads")
    }

    async fn record_sighting(&self, _: &NodeSighting, _: &[FailedTake]) -> Result<SightingWrite> {
        unreachable!("a node only reads")
    }

    async fn clear_take_failures(&self, _: ShardId, _: IncarnationId) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn advance_generation(&self, _: GenerationCounter) -> Result<GenerationAdvanceResult> {
        unreachable!("a node only reads")
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        unreachable!("a node only reads")
    }
}

/// A store from 0.9.1 whose four shards are on the older node 1.
pub(super) async fn previous_store() -> InMemoryStore {
    Fleet::start(&[1], &[8]).await.store.clone()
}

/// Node 1 gives these shards up, and node 8 takes them.
pub(super) async fn moves(store: &InMemoryStore, shards: impl IntoIterator<Item = u32>) {
    store.prepare_to_take().await.expect("the store records");
    for shard in shards.into_iter().map(ShardId) {
        gives_up(store, shard).await;
        takes(store, shard).await;
    }
}

pub(super) async fn gives_up(store: &InMemoryStore, shard: ShardId) {
    let leases = store.list_bundle_leases().await.expect("the leases");
    let lease = leases.iter().find(|lease| lease.bundle_id == shard);
    let epoch = lease.expect("node 1 holds it").epoch;
    let previous = store.previous_lease_repository();
    let released = previous.relinquish_bundle(shard, node(1).to_string(), epoch);
    released.await.expect("node 1 gives it up");
}

pub(super) async fn takes(store: &InMemoryStore, shard: ShardId) {
    let taken = store.try_acquire_bundle(shard, node(8).to_string(), String::new());
    assert!(matches!(taken.await, Ok(LeaseOutcome::Acquired { .. })));
}

pub(super) async fn finish(store: &InMemoryStore) {
    let written = store.record_upgrade_finished().await;
    assert_eq!(written.expect("the store writes"), FinishWrite::Recorded);
}

struct Node {
    /// The shared store, with the writers of this node.
    store: InMemoryStore,
    forms: SharedFormsHandle,
    /// Whether its start found the upgrade finished.
    starts_finished: bool,
    line: Arc<Line>,
    upgrade: NodeUpgrade,
    _tasks: RuntimeShutdownHandle,
    _release: watch::Sender<ControllerRelease>,
}

impl Node {
    async fn start(store: &InMemoryStore, replies: impl IntoIterator<Item = Reply>) -> Self {
        // On DSQL a start reads this by itself, before anything is admitted.
        let rows = store.upgrade_rows().await.expect("the store answers");
        let forms = SharedFormsHandle::new(match rows.finished {
            true => SharedForms::Current,
            false => SharedForms::Previous,
        });
        let line = Arc::new(Line {
            store: store.clone(),
            replies: Mutex::new(replies.into_iter().collect()),
            reads: watch::Sender::new(Vec::new()),
        });
        let tasks = RuntimeShutdownHandle::new();
        let (release, controllers) = watch::channel(ControllerRelease::Current);
        let parts = UpgradeParts {
            shared_forms: forms.clone(),
            ..bystander(line.clone(), controllers)
        };
        Self {
            store: store.clone().with_shared_forms(forms.clone()),
            forms,
            starts_finished: rows.finished,
            line,
            upgrade: NodeUpgrade::watch(&tasks, parts),
            _tasks: tasks,
            _release: release,
        }
    }

    /// From when on the node may refuse nothing any more, if the finish was
    /// written at `finish`. Read it once the node has seen the finish.
    ///
    /// If the read before the first one that shows it had failed, nothing bounds
    /// how long the store was away, and the node only has to go by that first
    /// one.
    fn must_accept_from(&self, finish: Instant) -> Instant {
        if self.starts_finished {
            return finish;
        }
        let reads = self.line.reads.borrow();
        let shows = |read: &Seen| read.finished && read.ended.is_some();
        let first = reads.iter().position(shows).expect("a read shows it");
        match reads[..first].last() {
            Some(Seen { ended: None, .. }) => reads[first].ended.expect("it has worked"),
            _ => finish + FIVE_SECONDS,
        }
    }

    /// Deprecate a namespace of its own. The answer is also the one that the
    /// edge goes by where it refuses a call itself.
    async fn deprecates(&self) -> bool {
        let edge = self.forms.require_current().is_ok();
        let namespace_id = NamespaceId::new();
        let registered = StoredNamespace {
            namespace_id,
            name: format!("{namespace_id:?}"),
            description: String::new(),
            owner_email: String::new(),
            data: BTreeMap::new(),
            is_global: false,
            visibility_enabled: true,
            state: NamespaceState::Registered,
            deletion: None,
            retention: StoreDuration::DAY,
            revision: 1,
        };
        let registered = self.store.create_namespace(registered).await;
        let deprecated = StoredNamespace {
            state: NamespaceState::Deprecated,
            ..registered.expect("every node may register one")
        };
        let accepted = match self.store.replace_namespace(deprecated, 1).await {
            Ok(_) => true,
            Err(error) => {
                assert!(error.is::<UpgradeNotFinished>(), "{error:#}");
                false
            }
        };
        assert_eq!(accepted, edge);
        accepted
    }
}

const CHANGED: &str = "INFO the upgrade is finished; shared data now has its new form";

/// The slowest way that still works: the read that has just begun doesn't show
/// the finish any more, and both it and the next one take as long as they may.
#[tokio::test(start_paused = true)]
async fn a_finish_just_after_a_read_arrives_within_five_seconds() {
    let store = previous_store().await;
    moves(&store, 0..4).await;
    let slow = Reply::After(Duration::from_millis(1999));
    let node = Node::start(&store, [AT_ONCE, slow, slow]).await;
    node.line.begun(2).await;
    advance(Duration::from_millis(1)).await;
    assert!(!node.deprecates().await);
    finish(&store).await;
    let finished = Instant::now();
    timeout(FIVE_SECONDS, node.forms.wait_until_current())
        .await
        .expect("the node learns it in time");
    assert_eq!(finished.elapsed(), Duration::from_millis(3998));
    assert!(node.deprecates().await);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_starts_after_the_finish_accepts_its_first_call() {
    let (log, _logging) = Log::start();
    let store = previous_store().await;
    moves(&store, 0..4).await;
    finish(&store).await;
    let node = Node::start(&store, [HANGS, AT_ONCE]).await;
    assert!(node.deprecates().await);
    settle().await;
    assert!(node.line.reads.borrow()[0].ended.is_none());

    // Its task finds the same later on. That is no news.
    sleep(Duration::from_secs(3600)).await;
    assert_eq!(node.line.reads.borrow().len(), 2);
    assert!(!log.lines().contains(&CHANGED.to_owned()));
}

#[tokio::test(start_paused = true)]
async fn a_node_that_starts_while_the_finish_is_written_changes_over() {
    let (log, _logging) = Log::start();
    let store = previous_store().await;
    moves(&store, 0..4).await;
    let node = Node::start(&store, []).await;
    finish(&store).await;
    assert!(!node.deprecates().await, "the start has said no");
    settle().await;
    assert!(node.deprecates().await);
    assert_eq!(node.line.reads.borrow().len(), 1);
    assert_eq!(log.lines(), [CHANGED]);
}

#[tokio::test(start_paused = true)]
async fn ten_failed_reads_keep_the_older_form() {
    let (log, _logging) = Log::start();
    let store = previous_store().await;
    moves(&store, 0..4).await;
    let failures = [[Reply::Fails, HANGS]; 5].concat();
    let node = Node::start(&store, [vec![AT_ONCE], failures].concat()).await;
    node.line.begun(1).await;
    settle().await;
    finish(&store).await;
    for reads in 2..=11 {
        node.line.begun(reads).await;
        settle().await;
        assert!(!node.deprecates().await, "after read {reads}");
    }
    node.line.begun(12).await;
    settle().await;
    assert!(node.deprecates().await);

    let lines = log.lines();
    let warnings = lines.iter().filter(|line| line.starts_with("WARN"));
    assert_eq!(warnings.count(), 1, "{lines:?}");
    assert_eq!(lines.last().map(String::as_str), Some(CHANGED));
}

/// An older node without a shard still lists the namespaces.
#[tokio::test(start_paused = true)]
async fn every_shard_moved_is_not_the_finish() {
    let store = previous_store().await;
    moves(&store, 0..4).await;
    let node = Node::start(&store, []).await;
    for _ in 0..60 {
        let heard = heartbeat(1, DataVersion(0));
        store.record_sighting(&heard, &[]).await.unwrap();
        sleep(Duration::from_secs(10)).await;
        let progress = node.upgrade.progress.borrow().clone();
        assert_eq!(progress.expect("a look").stage, MoveStage::AllMoved);
        assert!(!node.deprecates().await);
    }
    finish(&store).await;
    sleep(FIVE_SECONDS).await;
    assert!(node.deprecates().await);
}

/// "While shards move" begins with the recording. The first shard can move at any
/// time after it, and what waits for that shard has as little time as the rest.
#[tokio::test(start_paused = true)]
async fn reads_are_close_together_only_while_shards_move() {
    let store = previous_store().await;
    // Counted from the start of one read to the start of the next.
    let slow = Reply::After(Duration::from_millis(1500));
    let replies = [slow, AT_ONCE, slow, AT_ONCE, slow, HANGS, Reply::Fails];
    let node = Node::start(&store, replies).await;
    node.line.begun(3).await;
    store.prepare_to_take().await.expect("the store records");
    node.line.begun(6).await;
    settle().await;
    moves(&store, [0]).await;
    let moved = Instant::now();
    node.line.begun(8).await;
    settle().await;
    finish(&store).await;
    sleep(Duration::from_secs(3600)).await;

    let reads = node.line.reads.borrow().clone();
    let gaps = reads.windows(2).map(|two| two[1].begun - two[0].begun);
    assert_eq!(
        gaps.map(|gap| gap.as_millis()).collect::<Vec<_>>(),
        [
            5000, 5000, // The next one shows the recording.
            5000, 2000, 2000, 2000, 2000, // And this one the finish.
            2000,
        ]
    );
    // No shard had moved when the sixth began.
    assert_eq!(reads[5].begun, moved);
}

/// Three seconds are more than a read gets while shards move, and less than it
/// may take otherwise.
#[tokio::test(start_paused = true)]
async fn a_store_that_needs_three_seconds_is_still_read() {
    let store = previous_store().await;
    moves(&store, 0..4).await;
    let slow = Reply::After(Duration::from_secs(3));
    let replies = [AT_ONCE, slow, slow, slow, slow, AT_ONCE, HANGS, slow];
    let node = Node::start(&store, replies).await;
    node.line.begun(7).await;
    settle().await;
    finish(&store).await;
    timeout(Duration::from_secs(60), node.forms.wait_until_current())
        .await
        .expect("a read gets through");

    let reads = node.line.reads.borrow().clone();
    let took = |read: &Seen| read.ended.map(|ended| (ended - read.begun).as_secs());
    assert_eq!(
        reads.iter().map(took).collect::<Vec<_>>(),
        [
            Some(0),
            None, // Given up after two seconds, so the next ones may take five.
            Some(3),
            Some(3),
            Some(3),
            Some(0), // The store is fast again, and so is the limit.
            None,
            Some(3),
        ]
    );
    let gaps = reads.windows(2).map(|two| two[1].begun - two[0].begun);
    assert_eq!(
        gaps.map(|gap| gap.as_secs()).collect::<Vec<_>>(),
        [2, 2, 3, 3, 3, 2, 2]
    );
}

/// When the first shard moves in each case. All times are in milliseconds.
const FIRST_MARK: u64 = 10_000;

#[derive(Clone, Copy, Debug)]
enum When {
    Any(u64),
    /// Around the finish.
    Near(i64),
}

impl When {
    fn at(self, finish: u64) -> u64 {
        match self {
            Self::Any(at) => at,
            Self::Near(offset) => finish.saturating_add_signed(offset),
        }
    }
}

fn when(near: std::ops::Range<i64>) -> impl Strategy<Value = When> {
    prop_oneof![
        (0..70_000_u64).prop_map(When::Any),
        near.prop_map(When::Near)
    ]
}

/// The first read of a node may take five seconds. If it took more than three,
/// the finish could come during it and be shown only by the next one, more than
/// five seconds later.
fn reply() -> impl Strategy<Value = Reply> {
    prop_oneof![
        6 => (0..2500_u64).prop_map(|delay| Reply::After(Duration::from_millis(delay))),
        1 => Just(Reply::Fails),
        1 => Just(HANGS),
    ]
}

#[derive(Clone, Copy, Debug)]
enum Event {
    FirstMark,
    LastMarks,
    Finish,
    Start(usize),
    Call(usize),
}

async fn changes_over(
    finish_at: u64,
    all_moved_for: u64,
    joins: Vec<(When, Vec<Reply>)>,
    calls: Vec<(When, prop::sample::Index)>,
) {
    let count = joins.len();
    let mut events = vec![
        (FIRST_MARK, Event::FirstMark),
        (finish_at - all_moved_for, Event::LastMarks),
        (finish_at, Event::Finish),
    ];
    let starts = joins.iter().enumerate();
    events.extend(starts.map(|(node, (when, _))| (when.at(finish_at), Event::Start(node))));
    let calls = calls.iter();
    events.extend(calls.map(|(when, node)| (when.at(finish_at), Event::Call(node.index(count)))));
    events.sort_by_key(|(at, _)| *at);

    let began = Instant::now();
    let at = |millis| began + Duration::from_millis(millis);
    let store = previous_store().await;
    let mut nodes = Vec::new();
    nodes.resize_with(count, || None::<Node>);
    let mut answers = Vec::new();
    let mut finished = false;
    for (millis, event) in events {
        sleep_until(at(millis)).await;
        settle().await;
        match event {
            Event::FirstMark => moves(&store, [0]).await,
            Event::LastMarks => moves(&store, 1..4).await,
            Event::Finish => {
                finish(&store).await;
                finished = true;
            }
            Event::Start(node) => {
                let replies = joins[node].1.iter().copied();
                nodes[node] = Some(Node::start(&store, replies).await);
            }
            Event::Call(called) => {
                let Some(node) = &nodes[called] else { continue };
                let accepted = node.deprecates().await;
                assert!(finished || !accepted, "node {called} at {millis}");
                answers.push((called, at(millis), accepted));
            }
        }
    }

    // Until no planned reply is left.
    sleep(Duration::from_secs(200)).await;
    let mut latest = Vec::new();
    for node in &nodes {
        let node = node.as_ref().expect("every node has started");
        assert!(node.deprecates().await);
        latest.push(node.must_accept_from(at(finish_at)));
    }
    for (node, at, accepted) in answers {
        assert!(accepted || at < latest[node], "node {node} at {at:?}");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: online-upgrades, Property 6: Shared data keeps its older form until both facts hold
    #[test]
    fn a_node_changes_over_after_the_finish_and_within_five_seconds(
        finish_at in 20_000..60_000_u64,
        all_moved_for in 0..10_000_u64,
        joins in prop::collection::vec(
            (when(-8000..3000), prop::collection::vec(reply(), 0..30)),
            1..5,
        ),
        calls in prop::collection::vec((when(-3000..12_000), any::<prop::sample::Index>()), 0..30),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("a runtime")
            .block_on(changes_over(finish_at, all_moved_for, joins, calls));
    }
}

/// One call to each service that waits for the end of an upgrade, with why it
/// was refused.
async fn call_every_writer(address: std::net::SocketAddr) -> Vec<Option<Status>> {
    let address = format!("http://{address}");
    let workflow = WorkflowServiceClient::connect(address.clone()).await;
    let operator = OperatorServiceClient::connect(address).await;
    let mut workflow = workflow.expect("the node listens");
    let mut operator = operator.expect("the node listens");
    let ramp = api::SetWorkerDeploymentRampingVersionRequest {
        namespace: "default".into(),
        deployment_name: "reports".into(),
        build_id: "b".into(),
        percentage: 20.0,
        ignore_missing_task_queues: true,
        allow_no_pollers: true,
        ..Default::default()
    };
    let ramp = workflow.set_worker_deployment_ramping_version(ramp).await;
    let start = workflow.start_activity_execution(delayed_activity()).await;
    let removal = operator.remove_search_attributes(attribute_removal()).await;
    // The namespace takes no new work after this.
    let deprecation = workflow.deprecate_namespace(deprecation()).await;
    vec![ramp.err(), start.err(), removal.err(), deprecation.err()]
}

/// Set deployment "reports" up so that a ramp to its build "b" leaves a share of
/// the unversioned workers behind, on the one queue that only the current
/// version serves.
async fn deploy_reports(address: std::net::SocketAddr, store: &InMemoryStore) {
    let workflow = WorkflowServiceClient::connect(format!("http://{address}")).await;
    let mut workflow = workflow.expect("the node listens");
    let created = workflow.create_worker_deployment(api::CreateWorkerDeploymentRequest {
        namespace: "default".into(),
        deployment_name: "reports".into(),
        ..Default::default()
    });
    created.await.expect("the deployment is created");
    for build_id in ["a", "b"] {
        let version = api::CreateWorkerDeploymentVersionRequest {
            namespace: "default".into(),
            deployment_version: Some(deployment::WorkerDeploymentVersion {
                deployment_name: "reports".into(),
                build_id: build_id.into(),
            }),
            ..Default::default()
        };
        let created = workflow.create_worker_deployment_version(version).await;
        created.expect("the version is created");
    }
    let current = api::SetWorkerDeploymentCurrentVersionRequest {
        namespace: "default".into(),
        deployment_name: "reports".into(),
        build_id: "a".into(),
        ignore_missing_task_queues: true,
        allow_no_pollers: true,
        ..Default::default()
    };
    let current = workflow.set_worker_deployment_current_version(current);
    current.await.expect("version a is current");
    let share = api::SetWorkerDeploymentRampingVersionRequest {
        namespace: "default".into(),
        deployment_name: "reports".into(),
        percentage: 10.0,
        ignore_missing_task_queues: true,
        allow_no_pollers: true,
        ..Default::default()
    };
    let share = workflow.set_worker_deployment_ramping_version(share);
    share.await.expect("unversioned workers get a share");

    // As the first poll of a worker would add it.
    let key = DeploymentKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        deployment_name: DeploymentName("reports".into()),
    };
    let stored = store.load_deployment(&key).await.expect("the store reads");
    let mut stored = stored.expect("the deployment");
    let token = stored.conflict_token;
    let version = stored.versions.get_mut(&BuildId("a".into()));
    let queues = &mut version.expect("version a").polled_task_queues;
    queues.insert(VersionTaskQueue {
        name: "reports".into(),
        task_queue_type: DeploymentTaskQueueType::Workflow,
    });
    let written = store.put_deployment(stored, Some(token)).await;
    assert!(matches!(written, Ok(DeploymentCasResult::Applied { .. })));
}

/// The node is built as `tokeirad` builds it, so a service that got a handle of
/// its own there would go on refusing.
#[tokio::test]
async fn one_finish_reaches_every_writer() {
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let mut controller = Controller::start().await;
    let config = node_config(&controller, &directory);
    let store = InMemoryStore::with_shard_count(SHARDS)
        .with_shared_forms(SharedFormsHandle::new(SharedForms::Previous));
    store.make_previous_store().await;
    let control = Arc::new(store.clone());
    let stack = start_stack(config, store.clone(), control, false).await;
    let (_, address, ..) = &stack;
    let mut membership = controller.membership().await;
    membership.offer(0..SHARDS);
    membership.all_serve().await;
    let operator = OperatorServiceClient::connect(format!("http://{address}")).await;
    let mut operator = operator.expect("the node listens");
    let added = operator.add_search_attributes(paid_attribute()).await;
    added.expect("the attribute is added");
    deploy_reports(*address, &store).await;

    for refused in call_every_writer(*address).await {
        let refused = refused.expect("the call waits");
        assert_eq!(refused.code(), Code::Unavailable);
        assert_eq!(refused.message(), UpgradeNotFinished.to_string());
    }
    finish(&store).await;
    tokio::time::pause();
    advance(FIVE_SECONDS).await;
    settle().await;
    tokio::time::resume();
    for refused in call_every_writer(*address).await {
        assert!(refused.is_none(), "{refused:?}");
    }
}
