//! Targets whose workflows other nodes own.

use std::{
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tokeira_edge::{
    BatchTargetError, BatchTargetForwarder, EdgeError, EdgeResult, EdgeRouter,
    ForwardedBatchTarget, RouteTarget,
    grpc::{
        batch_delivery::{BatchDeliveryGrpc, RemoteBatchTargets},
        workflow_offer::PeerOfferEndpoint,
    },
};
use tokeira_proto::public::temporal::api::{
    common::v1::WorkflowExecution, enums::v1::BatchOperationState as State,
};
use tokeira_runtime::WorkflowExecutionRef;
use tokeira_storage::BatchOperationRepository as _;
use tokeira_types::{DEFAULT_NAMESPACE_ID, NamespaceId, TaskKind};
use tokio::{net::TcpListener, sync::Notify, time::Instant};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing::{Event, Level, Subscriber, field::Field};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
    util::SubscriberInitExt as _,
};
use uuid::Uuid;

use super::{
    assert_one_reset_made_twice,
    cluster::{Cluster, Node, key, listed, queried, signal},
    left_behind, names,
    recording_runtime::RecordingRuntime,
    reset_to_build, sorted, unnamed,
};

/// Another node owns every workflow whose ID ends with an odd digit.
struct OddsElsewhere(String);

#[async_trait]
impl EdgeRouter for OddsElsewhere {
    async fn route_workflow(
        &self,
        _namespace_id: NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<RouteTarget> {
        let odd = workflow_id.ends_with(['1', '3', '5', '7', '9']);
        Ok(if odd {
            RouteTarget::Remote {
                target: self.0.clone(),
            }
        } else {
            RouteTarget::Local
        })
    }

    async fn route_task_queue(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: &str,
        _task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }
}

/// The owner of the odd workflows is dead, and this node takes them over at `at`.
struct OddsMoveHere {
    at: Instant,
}

#[async_trait]
impl EdgeRouter for OddsMoveHere {
    async fn route_workflow(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<RouteTarget> {
        if Instant::now() < self.at {
            let dead = OddsElsewhere("dead:7233".to_owned());
            return dead.route_workflow(namespace_id, workflow_id).await;
        }
        Ok(RouteTarget::Local)
    }

    async fn route_task_queue(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: &str,
        _task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }
}

fn peer() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().expect("material");
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).expect("verifier"),
        material.signer(material.profile()).expect("signer"),
    ))
}

/// Serve `node`'s end of the call on a socket, and return its address.
async fn serve(node: &Node, peer: Arc<PeerOfferEndpoint>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let service = BatchDeliveryGrpc::new(node.service.clone(), Some(peer)).into_service();
    let server = Server::builder().add_service(service);
    tokio::spawn(server.serve_with_incoming(TcpListenerStream::new(listener)));
    address
}

/// One node works the batch and sends each target to the owner of its workflow, with
/// the request ID that it would send itself.
#[tokio::test]
async fn a_batch_reaches_the_workflows_of_other_nodes() {
    let (cluster, mut targets) = Cluster::with_workflows(8).await;
    targets.push(WorkflowExecution {
        workflow_id: "gone-9".to_owned(),
        run_id: String::new(),
    });
    let peer = peer();
    let b = cluster.node("b", RecordingRuntime::default()).await;
    let owner = serve(&b, peer.clone()).await;
    let router = Arc::new(OddsElsewhere(owner));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(Arc::new(RemoteBatchTargets::new(peer)))
        })
        .await;
    let request = listed("job", signal(), targets);
    a.start(request.clone()).await.expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 9, 9, 0));
    let (at_a, at_b) = (cluster.signalled(&a.runtime), cluster.signalled(&b.runtime));
    let evens = ["wf-0000", "wf-0002", "wf-0004", "wf-0006"].map(str::to_owned);
    assert_eq!(sorted(cluster.touched(&a.runtime)), evens);
    assert_eq!(at_b.len(), 4);

    let row = cluster.stored("job").await.expect("stored");
    let deleted = cluster.store.delete_batch_operation(&row.version()).await;
    deleted.expect("delete").applied().expect("current");
    let alone = cluster.node("c", RecordingRuntime::default()).await;
    alone.start(request).await.expect("start");
    alone.finish().await;
    let sort = |mut calls: Vec<(String, String)>| {
        calls.sort();
        calls
    };
    assert_eq!(
        sort(at_a.into_iter().chain(at_b).collect()),
        sort(cluster.signalled(&alone.runtime))
    );
}

/// The owner of a workflow reads from the store whether the batch is still worked
/// under the caller's lease. A caller that is late changes nothing.
#[tokio::test]
async fn an_owner_refuses_a_node_that_does_not_work_the_batch() {
    let (cluster, _) = Cluster::with_workflows(1).await;
    let row = left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let peer = peer();
    let b = cluster.node("b", RecordingRuntime::default()).await;
    let owner = serve(&b, peer.clone()).await;
    let calls = RemoteBatchTargets::new(peer);
    let asked = ForwardedBatchTarget {
        batch: row.id(),
        epoch: row.lease.epoch,
        target: WorkflowExecutionRef {
            workflow_id: "wf-0000".to_owned(),
            run_id: None,
        },
    };
    let limit = Duration::from_secs(20);
    calls
        .apply(&owner, &asked, limit)
        .await
        .expect("the batch is worked under this lease");
    assert_eq!(b.runtime.calls().len(), 1);

    let mut later = asked.clone();
    later.epoch += 1;
    let mut other_life = asked.clone();
    other_life.batch.incarnation = Uuid::from_u128(5);
    let mut unknown = asked.clone();
    unknown.batch.key = key("other");
    for refused in [&later, &other_life, &unknown] {
        let answer = calls.apply(&owner, refused, limit).await;
        assert!(
            matches!(
                answer,
                Err(BatchTargetError::Failed(
                    EdgeError::RemoteRouteUnsupported { .. }
                ))
            ),
            "{answer:?}"
        );
    }
    cluster.store.lapse_batch_operation_lease(&key("job")).await;
    let gone = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let nobody = gone.local_addr().expect("address").to_string();
    drop(gone);
    for node in [&owner, &nobody] {
        let answer = calls.apply(node, &asked, limit).await;
        assert!(
            matches!(
                &answer,
                Err(BatchTargetError::Failed(EdgeError::RemoteRouteUnsupported { target }))
                    if target == node
            ),
            "{answer:?}"
        );
    }
    assert_eq!(b.runtime.calls().len(), 1);
}

/// Takes every target and never answers.
#[derive(Debug, Default)]
struct SilentPeer(Notify);

#[async_trait]
impl BatchTargetForwarder for SilentPeer {
    async fn apply(
        &self,
        _: &str,
        _: &ForwardedBatchTarget,
        _: Duration,
    ) -> Result<(), BatchTargetError> {
        self.0.notify_one();
        std::future::pending().await
    }
}

/// Neither a shutdown nor a stop waits for the answer of another node.
#[tokio::test(start_paused = true)]
async fn a_batch_that_ends_waits_for_no_other_node() {
    for shut_down in [true, false] {
        let (cluster, targets) = Cluster::with_workflows(2).await;
        let silent = Arc::new(SilentPeer::default());
        let router = Arc::new(OddsElsewhere("silent:7233".to_owned()));
        let a = cluster
            .node_with("a", RecordingRuntime::default(), router, |host| {
                host.with_forwarder(silent.clone())
            })
            .await;
        a.start(listed("job", signal(), targets))
            .await
            .expect("start");
        silent.0.notified().await;
        let began = Instant::now();
        if shut_down {
            a.shut_down().await;
        } else {
            a.stop("job").await.expect("stop");
            a.finish().await;
        }
        assert!(began.elapsed() < Duration::from_millis(100));
        assert_eq!(cluster.touched(&a.runtime), names(0..1));
    }
}

/// When a node dies, its workflows belong to nobody until the leases of its shards
/// lapse. A batch waits for them, and no target fails.
#[tokio::test(start_paused = true)]
async fn a_batch_outwaits_the_move_of_a_shard() {
    let (cluster, targets) = Cluster::with_workflows(20).await;
    let began = Instant::now();
    let moved = Duration::from_secs(60);
    let router = Arc::new(OddsMoveHere { at: began + moved });
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| host)
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 20, 20, 0));
    assert!(began.elapsed() < moved + Duration::from_secs(5));
}

/// Looks up every owner at once, but takes 25 seconds for the second look-up.
#[derive(Default)]
struct SlowOnce(AtomicUsize);

#[async_trait]
impl EdgeRouter for SlowOnce {
    async fn route_workflow(&self, _: NamespaceId, _: &str) -> EdgeResult<RouteTarget> {
        if self.0.fetch_add(1, Ordering::Relaxed) == 1 {
            tokio::time::sleep(Duration::from_secs(25)).await;
        }
        Ok(RouteTarget::Local)
    }

    async fn route_task_queue(
        &self,
        _: NamespaceId,
        _: &str,
        _: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }
}

/// A node may send for 20 seconds after its last renewal. A look-up that began in time
/// and ends later sends nothing until the lease is renewed.
#[tokio::test(start_paused = true)]
async fn a_slow_look_up_does_not_outlast_the_lease() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    cluster.store.stall_lease_renewals();
    let router = Arc::new(SlowOnce::default());
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| host)
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert_eq!(a.runtime.calls(), []);
    cluster.store.resume_lease_renewals();
    a.finish().await;
    assert_eq!(cluster.touched(&a.runtime), names(0..1));
    assert_eq!(a.progress("job").await, (State::Completed, 1, 1, 0));
}

/// Counts the warnings of the thread it is set for.
#[derive(Clone, Default)]
pub(super) struct Warnings(pub(super) Arc<AtomicUsize>);

impl<S: Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Counts the events below a warning whose message begins with some text.
#[derive(Clone)]
pub(super) struct Messages {
    begins: &'static str,
    seen: Arc<AtomicUsize>,
}

impl Messages {
    pub(super) fn of(begins: &'static str) -> Self {
        Self {
            begins,
            seen: Arc::default(),
        }
    }

    pub(super) fn count(&self) -> usize {
        self.seen.load(Ordering::Relaxed)
    }
}

impl<S: Subscriber> Layer<S> for Messages {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let quiet = *event.metadata().level() > Level::WARN;
        event.record(&mut |field: &Field, value: &dyn fmt::Debug| {
            let found = field.name() == "message" && format!("{value:?}").starts_with(self.begins);
            self.seen
                .fetch_add(usize::from(quiet && found), Ordering::Relaxed);
        });
    }
}

/// Refuses the credential of every call.
#[derive(Debug, Default)]
struct OtherKey(AtomicUsize);

#[async_trait]
impl BatchTargetForwarder for OtherKey {
    async fn apply(
        &self,
        _: &str,
        _: &ForwardedBatchTarget,
        _: Duration,
    ) -> Result<(), BatchTargetError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Err(BatchTargetError::CredentialRefused("no".to_owned()))
    }
}

/// No wait mends a wrong key. The targets fail after 51 attempts of two calls each, as
/// for any other error that v1.32.0's frontend client repeats once, and the log says so
/// once.
#[tokio::test(start_paused = true)]
async fn a_refused_credential_fails_its_targets_without_a_wait() {
    let warnings = Warnings::default();
    let _logs = tracing_subscriber::registry()
        .with(warnings.clone())
        .set_default();
    let (cluster, targets) = Cluster::with_workflows(10).await;
    let other = Arc::new(OtherKey::default());
    let router = Arc::new(OddsElsewhere("other:7233".to_owned()));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(other.clone())
        })
        .await;
    let began = Instant::now();
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 10, 5, 5));
    assert_eq!(other.0.load(Ordering::Relaxed), 5 * 51 * 2);
    assert!(began.elapsed() < Duration::from_secs(30));
    assert_eq!(warnings.0.load(Ordering::Relaxed), 1);
}

/// A target whose owner can't be reached is retried like any other, and fails by
/// itself after its last attempt.
#[tokio::test(start_paused = true)]
async fn a_target_without_a_reachable_owner_fails_alone() {
    let (cluster, targets) = Cluster::with_workflows(2).await;
    let router = Arc::new(OddsElsewhere("nowhere:7233".to_owned()));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| host)
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 2, 1, 1));
}

/// A node of the previous release, which doesn't know the call, until `replaced`. The
/// node that then has its address applies what it is sent.
#[derive(Debug)]
struct Upgraded {
    replaced: Instant,
    asked: AtomicUsize,
    applied: Mutex<Vec<String>>,
}

impl Upgraded {
    fn at(replaced: Instant) -> Arc<Self> {
        Arc::new(Self {
            replaced,
            asked: AtomicUsize::default(),
            applied: Mutex::default(),
        })
    }
}

#[async_trait]
impl BatchTargetForwarder for Upgraded {
    async fn apply(
        &self,
        _: &str,
        target: &ForwardedBatchTarget,
        _: Duration,
    ) -> Result<(), BatchTargetError> {
        if Instant::now() < self.replaced {
            self.asked.fetch_add(1, Ordering::Relaxed);
            return Err(BatchTargetError::UnknownCall);
        }
        self.applied
            .lock()
            .expect("no test panics with this lock")
            .push(target.target.workflow_id.clone());
        Ok(())
    }
}

/// A batch outwaits a node that doesn't know the call, however long the node stays. No
/// target fails by it, and the targets of other nodes don't wait.
#[tokio::test(start_paused = true)]
async fn a_batch_outwaits_a_node_of_the_previous_release() {
    let (cluster, targets) = Cluster::with_workflows(200).await;
    let began = Instant::now();
    let stays = Duration::from_secs(2 * 3600);
    let old = Upgraded::at(began + stays);
    let router = Arc::new(OddsElsewhere("old:7233".to_owned()));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(old.clone())
        })
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    // At 50 a second, 100 targets of this node take two.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(cluster.touched(&a.runtime).len(), 100);
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 200, 200, 0));
    assert!(began.elapsed() < stays + Duration::from_secs(10));
    let odds: Vec<_> = names(0..200).into_iter().skip(1).step_by(2).collect();
    let applied = old.applied.lock().expect("no test panics with this lock");
    assert_eq!(sorted(applied.clone()), odds);
    // The first five targets ask at once, and after that one does every five seconds.
    assert!(old.asked.load(Ordering::Relaxed) <= 5 + 2 * 3600 / 5);
}

/// A target that waits for its owner to be upgraded goes on as soon as its shard has
/// another owner.
#[tokio::test(start_paused = true)]
async fn a_target_leaves_a_node_of_the_previous_release_with_its_shard() {
    let (cluster, targets) = Cluster::with_workflows(10).await;
    let began = Instant::now();
    let moved = Duration::from_millis(62_500);
    let never = Upgraded::at(began + Duration::from_secs(365 * 24 * 3600));
    let router = Arc::new(OddsMoveHere { at: began + moved });
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(never.clone())
        })
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 10, 10, 0));
    assert_eq!(sorted(cluster.touched(&a.runtime)), names(0..10));
    assert!(began.elapsed() < moved + Duration::from_millis(1_500));
}

/// While the flag is set, a node of the previous release owns every workflow.
#[derive(Default)]
struct WithOldNode(AtomicBool);

#[async_trait]
impl EdgeRouter for WithOldNode {
    async fn route_workflow(&self, _: NamespaceId, _: &str) -> EdgeResult<RouteTarget> {
        Ok(if self.0.load(Ordering::Relaxed) {
            RouteTarget::Remote {
                target: "old:7233".to_owned(),
            }
        } else {
            RouteTarget::Local
        })
    }

    async fn route_task_queue(
        &self,
        _: NamespaceId,
        _: &str,
        _: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }
}

/// The answer to a reset is lost, and then the workflow's shard goes to a node that doesn't
/// know the call. When the target's wait is over, the batch repeats the reset of the run
/// that it had found, and leaves the run that the reset made alone.
#[tokio::test(start_paused = true)]
async fn a_target_that_waits_for_an_upgrade_keeps_the_run_to_reset() {
    let cluster = Cluster::new();
    let run = cluster.seed_build("blue").await;
    let never = Upgraded::at(Instant::now() + Duration::from_secs(365 * 24 * 3600));
    let router = Arc::new(WithOldNode::default());
    let a = cluster
        .node_with(
            "a",
            RecordingRuntime::losing_a_reset(),
            router.clone(),
            |host| host.with_forwarder(never.clone()),
        )
        .await;
    a.start(listed("job", reset_to_build(false), vec![unnamed(&run)]))
        .await
        .expect("start");
    a.runtime.arrived(1).await;
    cluster.reset(&run).await;
    router.0.store(true, Ordering::Relaxed);
    a.runtime.open();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(never.asked.load(Ordering::Relaxed) > 0);
    assert_eq!(a.runtime.calls().len(), 1);
    router.0.store(false, Ordering::Relaxed);
    a.finish().await;
    assert_one_reset_made_twice(&a, &run).await;
}

/// A node without peer credentials answers like one of the previous release, and nothing but
/// the log tells an operator why batches wait for it. The log says it once, however many
/// batches there are.
#[tokio::test(start_paused = true)]
async fn a_node_that_batches_wait_for_is_logged_once() {
    let warnings = Warnings::default();
    let _logs = tracing_subscriber::registry()
        .with(warnings.clone())
        .set_default();
    let (cluster, targets) = Cluster::with_workflows(20).await;
    let stays = Duration::from_secs(60);
    let old = Upgraded::at(Instant::now() + stays);
    let router = Arc::new(OddsElsewhere("old:7233".to_owned()));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(old.clone())
        })
        .await;
    let jobs = ["one", "two", "three"];
    for job in jobs {
        a.start(listed(job, signal(), targets.clone()))
            .await
            .expect("start");
    }
    a.finish().await;
    for job in jobs {
        assert_eq!(a.progress(job).await, (State::Completed, 20, 20, 0));
    }
    assert_eq!(warnings.0.load(Ordering::Relaxed), 1);
    // What one batch has learned of the node keeps the others from asking it too.
    assert!(old.asked.load(Ordering::Relaxed) <= 5 * jobs.len() + 60 / 5);
}

/// Without peer credentials until `configured`, and then with others than this node's.
#[derive(Debug)]
struct WrongKeyLater {
    configured: Instant,
}

#[async_trait]
impl BatchTargetForwarder for WrongKeyLater {
    async fn apply(
        &self,
        _: &str,
        _: &ForwardedBatchTarget,
        _: Duration,
    ) -> Result<(), BatchTargetError> {
        Err(if Instant::now() < self.configured {
            BatchTargetError::UnknownCall
        } else {
            BatchTargetError::CredentialRefused("no".to_owned())
        })
    }
}

/// A node that refuses the credential knows the call. The targets that waited for it to
/// learn the call all go on then, and not one every five seconds.
#[tokio::test(start_paused = true)]
async fn a_node_that_learned_the_call_but_refuses_the_key_is_not_waited_for() {
    let (cluster, targets) = Cluster::with_workflows(40).await;
    let configured = Instant::now() + Duration::from_secs(20);
    let router = Arc::new(OddsElsewhere("other:7233".to_owned()));
    let a = cluster
        .node_with("a", RecordingRuntime::default(), router, |host| {
            host.with_forwarder(Arc::new(WrongKeyLater { configured }))
        })
        .await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert_eq!(a.progress("job").await, (State::Completed, 40, 20, 20));
    // Each fails after 51 attempts of 200 ms, five targets at a time.
    assert!(configured.elapsed() < Duration::from_secs(50));
}

/// Neither a stop nor a shutdown waits for a node to be upgraded.
#[tokio::test(start_paused = true)]
async fn a_batch_that_ends_waits_for_no_upgrade() {
    for shut_down in [true, false] {
        let (cluster, targets) = Cluster::with_workflows(20).await;
        let never = Upgraded::at(Instant::now() + Duration::from_secs(365 * 24 * 3600));
        let router = Arc::new(OddsElsewhere("old:7233".to_owned()));
        let a = cluster
            .node_with("a", RecordingRuntime::default(), router, |host| {
                host.with_forwarder(never.clone())
            })
            .await;
        a.start(listed("job", signal(), targets))
            .await
            .expect("start");
        tokio::time::sleep(Duration::from_millis(30_300)).await;
        let ended = Instant::now();
        if shut_down {
            a.shut_down().await;
        } else {
            a.stop("job").await.expect("stop");
            a.finish().await;
        }
        assert!(ended.elapsed() < Duration::from_millis(100));
        assert_eq!(cluster.touched(&a.runtime).len(), 10);
    }
}
