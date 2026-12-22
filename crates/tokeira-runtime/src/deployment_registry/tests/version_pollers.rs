//! A version whose workers poll another node, seen from the node that decides
//! whether the version can go.

use std::collections::VecDeque;

use super::*;
use crate::HeldQueueStats;

const DEPLOYMENT: &str = "d";

/// The home of a version's queues, with the record of the polls it received.
/// While `silent`, it gives no answer.
#[derive(Debug)]
struct OtherNode {
    registry: DeploymentRegistry,
    silent: AtomicBool,
    asked: Mutex<Vec<(BTreeSet<String>, BTreeSet<String>)>>,
    /// What happens on this node while each question is on its way.
    meanwhile: Mutex<VecDeque<Meanwhile>>,
}

/// A worker's poll for a new queue, if there is one, and then an answer from now on.
#[derive(Debug)]
struct Meanwhile {
    poll: Option<RegisterPolledDeployment>,
    recorded: bool,
    answers: bool,
}

#[async_trait::async_trait]
impl PeerPollRecords for OtherNode {
    async fn recently_polled(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<BuildId>,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> PeerPolls {
        self.asked.lock().unwrap().push((
            builds.iter().map(|build| build.0.clone()).collect(),
            queues.iter().map(|queue| queue.name.clone()).collect(),
        ));
        let answer = if self.silent.load(Ordering::SeqCst) {
            PeerPolls {
                unanswered: queues.clone(),
                ..Default::default()
            }
        } else {
            PeerPolls {
                polled: self.registry.builds_polled_here(
                    namespace_id,
                    deployment,
                    builds,
                    queues,
                    self.registry.now(),
                ),
                ..Default::default()
            }
        };
        let meanwhile = self.meanwhile.lock().unwrap().pop_front();
        if let Some(meanwhile) = meanwhile {
            self.silent.store(!meanwhile.answers, Ordering::SeqCst);
            if let Some(poll) = meanwhile.poll {
                let (build, queue) = (poll.build_id.0.clone(), poll.task_queue.clone());
                self.registry
                    .register_polled_deployment(poll)
                    .await
                    .unwrap();
                if meanwhile.recorded {
                    let kind = WorkerTaskClass::Workflow;
                    record_poll(&self.registry, namespace_id, &build, &queue, kind);
                }
            }
        }
        answer
    }

    async fn held_stats(
        &self,
        _: NamespaceId,
        _: &WorkerDeploymentVersionKey,
        _: &BTreeSet<VersionTaskQueue>,
    ) -> BTreeMap<VersionTaskQueue, [HeldQueueStats; 2]> {
        unreachable!("no test here describes a version")
    }

    async fn routing_changed(&self, _: NamespaceId) {
        unreachable!("no test here announces a change")
    }
}

struct Cluster {
    ns: NamespaceId,
    clock: Arc<AdjustableClock>,
    store: Arc<InMemoryStore>,
    /// Serves the request. No worker polls it.
    serving: DeploymentRegistry,
    home: Arc<OtherNode>,
}

impl Cluster {
    fn new() -> Self {
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let store = Arc::new(InMemoryStore::default());
        let node = || {
            DeploymentRegistry::with_clock_and_repositories(
                store.clone(),
                store.clone(),
                WorkerRegistry::default(),
                clock.clone(),
            )
        };
        let (serving, home) = (node(), node());
        let home = Arc::new(OtherNode {
            registry: home,
            silent: AtomicBool::new(false),
            asked: Mutex::default(),
            meanwhile: Mutex::default(),
        });
        serving.set_peer_poll_records(home.clone());
        Self {
            ns: NamespaceId::new(),
            clock,
            store,
            serving,
            home,
        }
    }

    fn registration(&self, build: &str, queue: &str) -> RegisterPolledDeployment {
        register_polled_cmd(
            self.ns,
            DEPLOYMENT,
            build,
            queue,
            DeploymentTaskQueueType::Workflow,
        )
    }

    async fn delete(&self, build: &str) -> Result<(), RegistryError> {
        self.serving
            .delete_version(delete_version_cmd(
                self.ns,
                DEPLOYMENT,
                Some(build),
                "",
                false,
            ))
            .await
    }

    async fn record(&self) -> StoredWorkerDeployment {
        let key = deployment_key(self.ns, DEPLOYMENT);
        self.store.load_deployment(&key).await.unwrap().unwrap()
    }

    /// Fill the deployment to its version limit, oldest first, with a queue each.
    async fn fill(&self) {
        let create = create_cmd(self.ns, DEPLOYMENT, "request");
        self.serving.create_deployment(create).await.unwrap();
        let mut record = self.record().await;
        let expected = record.conflict_token;
        for index in 0..MAX_VERSIONS_PER_DEPLOYMENT {
            let mut version = stored_version(&format!("b{index}"));
            version.create_time += Duration::seconds(i64::try_from(index).unwrap());
            version.polled_task_queues.insert(VersionTaskQueue {
                name: format!("q{index}"),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
            record.versions.insert(version.build_id.clone(), version);
        }
        self.store
            .put_deployment(record, Some(expected))
            .await
            .unwrap();
    }
}

fn record_poll(
    node: &DeploymentRegistry,
    ns: NamespaceId,
    build: &str,
    queue: &str,
    kind: WorkerTaskClass,
) {
    node.worker_registry().register(
        WorkerVersionQueue {
            namespace_id: ns,
            task_queue: TaskQueueName(queue.into()),
            task_class: kind,
            deployment: DeploymentId(DEPLOYMENT.into()),
            build_id: RuntimeBuildId(build.into()),
        },
        WorkerIdentity("worker".into()),
        node.now(),
    );
}

fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
    names.map(str::to_owned).into()
}

#[tokio::test]
async fn a_version_polled_on_another_node_stays_until_its_last_poll_is_old() {
    for (kind, queue_type) in [
        (WorkerTaskClass::Workflow, DeploymentTaskQueueType::Workflow),
        (WorkerTaskClass::Activity, DeploymentTaskQueueType::Activity),
    ] {
        let cluster = Cluster::new();
        let mut poll = cluster.registration("b", "q");
        poll.task_queue_type = queue_type;
        let home = &cluster.home.registry;
        home.register_polled_deployment(poll).await.unwrap();
        record_poll(home, cluster.ns, "b", "q", kind);
        let before = cluster.record().await;

        cluster.clock.advance(ACTIVE_POLLER_WINDOW);
        assert_eq!(
            cluster.delete("b").await.unwrap_err().to_string(),
            "worker deployment precondition failed: version 'd:b' cannot be deleted since it has active \
             pollers"
        );
        assert_eq!(cluster.record().await, before);

        cluster.clock.advance(Duration::NANOSECOND);
        cluster.delete("b").await.unwrap();
        assert!(cluster.record().await.versions.is_empty());
    }
}

#[tokio::test]
async fn a_home_that_does_not_answer_refuses_the_delete_until_it_does() {
    let cluster = Cluster::new();
    let poll = cluster.registration("b", "q");
    let home = &cluster.home.registry;
    home.register_polled_deployment(poll).await.unwrap();
    cluster.home.silent.store(true, Ordering::SeqCst);
    let before = cluster.record().await;

    let refused = cluster.delete("b").await.unwrap_err();
    assert!(matches!(refused, RegistryError::PollersUnknown(_)));
    assert_eq!(cluster.record().await, before);
    assert_eq!(cluster.home.asked.lock().unwrap().len(), 1);

    cluster.home.silent.store(false, Ordering::SeqCst);
    cluster.delete("b").await.unwrap();
}

#[tokio::test]
async fn only_a_version_that_could_go_is_asked_about() {
    let cluster = Cluster::new();
    for build in ["current", "draining", "managed"] {
        let poll = cluster.registration(build, "q");
        cluster
            .serving
            .register_polled_deployment(poll)
            .await
            .unwrap();
    }
    for current in ["draining", "current"] {
        cluster
            .serving
            .set_current_version(set_current_cmd(cluster.ns, DEPLOYMENT, Some(current), None))
            .await
            .unwrap();
    }
    for (build, reason) in [
        ("current", "is current or ramping"),
        ("draining", "is draining"),
    ] {
        let error = cluster.delete(build).await.unwrap_err();
        assert!(error.to_string().ends_with(reason), "{error}");
    }
    let manager = Some(NewManagerIdentity::ManagerIdentity("manager".into()));
    cluster
        .serving
        .set_manager(set_manager_cmd(
            cluster.ns,
            DEPLOYMENT,
            manager,
            None,
            "operator-a",
        ))
        .await
        .unwrap();
    assert!(matches!(
        cluster.delete("managed").await.unwrap_err(),
        RegistryError::FailedPrecondition(text) if text.contains("manager")
    ));
    assert!(cluster.home.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_poll_on_a_sticky_queue_does_not_hold_the_version() {
    for on_home in [false, true] {
        let cluster = Cluster::new();
        let poll = cluster.registration("b", "q");
        let home = &cluster.home.registry;
        home.register_polled_deployment(poll).await.unwrap();
        let node = if on_home { home } else { &cluster.serving };
        record_poll(node, cluster.ns, "b", "sticky", WorkerTaskClass::Workflow);
        cluster.delete("b").await.unwrap();
    }
}

#[tokio::test]
async fn a_queue_added_while_the_home_is_asked_is_asked_about_too() {
    let cluster = Cluster::new();
    let poll = cluster.registration("b", "q");
    let home = &cluster.home.registry;
    home.register_polled_deployment(poll).await.unwrap();
    cluster.home.meanwhile.lock().unwrap().push_back(Meanwhile {
        poll: Some(cluster.registration("b", "late")),
        recorded: true,
        answers: true,
    });

    assert!(matches!(
        cluster.delete("b").await.unwrap_err(),
        RegistryError::FailedPrecondition(text) if text.ends_with("active pollers")
    ));
    assert_eq!(
        *cluster.home.asked.lock().unwrap(),
        [
            (names(["b"]), names(["q"])),
            (names(["b"]), names(["late", "q"])),
        ]
    );
}

#[tokio::test]
async fn an_answer_in_the_second_round_counts() {
    for answers in [true, false] {
        let cluster = Cluster::new();
        let poll = cluster.registration("b", "q");
        let home = &cluster.home.registry;
        home.register_polled_deployment(poll).await.unwrap();
        cluster.home.silent.store(true, Ordering::SeqCst);
        cluster.home.meanwhile.lock().unwrap().push_back(Meanwhile {
            poll: Some(cluster.registration("b", "late")),
            recorded: false,
            answers,
        });

        let deleted = cluster.delete("b").await;
        if answers {
            deleted.unwrap();
        } else {
            assert!(matches!(deleted, Err(RegistryError::PollersUnknown(_))));
        }
        assert_eq!(cluster.home.asked.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn a_worker_that_keeps_adding_queues_costs_two_rounds() {
    let cluster = Cluster::new();
    let poll = cluster.registration("b", "q");
    let home = &cluster.home.registry;
    home.register_polled_deployment(poll).await.unwrap();
    for queue in ["late", "later", "latest"] {
        cluster.home.meanwhile.lock().unwrap().push_back(Meanwhile {
            poll: Some(cluster.registration("b", queue)),
            recorded: false,
            answers: true,
        });
    }

    let refused = cluster.delete("b").await.unwrap_err();
    assert!(matches!(refused, RegistryError::PollersUnknown(_)));
    assert_eq!(cluster.home.asked.lock().unwrap().len(), 2);
    assert_eq!(cluster.home.meanwhile.lock().unwrap().len(), 1);
}

/// The second question repeats every version that lacks an answer. An answer about
/// one version says nothing of another one that shares its queue.
#[tokio::test]
async fn the_second_round_asks_again_about_every_version_without_an_answer() {
    let cluster = Cluster::new();
    cluster.fill().await;
    let home = &cluster.home.registry;
    for build in ["b0", "b1"] {
        let poll = cluster.registration(build, "shared");
        home.register_polled_deployment(poll).await.unwrap();
    }
    record_poll(home, cluster.ns, "b1", "shared", WorkerTaskClass::Workflow);
    cluster.home.silent.store(true, Ordering::SeqCst);
    cluster.home.meanwhile.lock().unwrap().push_back(Meanwhile {
        poll: Some(cluster.registration("b0", "late")),
        recorded: true,
        answers: true,
    });

    let create = create_version_cmd(cluster.ns, DEPLOYMENT, "new", "version-request");
    cluster.serving.create_version(create).await.unwrap();
    let after = cluster.record().await;
    for (build, kept) in [("b0", true), ("b1", true), ("b2", false), ("new", true)] {
        assert_eq!(
            after.versions.contains_key(&BuildId(build.into())),
            kept,
            "{build}"
        );
    }
    let asked = cluster.home.asked.lock().unwrap();
    assert_eq!(asked.len(), 2);
    let mut second = asked[1].clone();
    assert!(second.1.remove("late"));
    assert_eq!(second, asked[0]);
}

/// v1.32.0 asks matching only for the types that the version registered for the
/// queue, and counts the pollers of each of the three types
/// (`service/worker/workerdeployment/version_activities.go:159-184 @ v1.32.0`).
#[tokio::test]
async fn only_a_poll_for_a_registered_type_holds_the_version() {
    let kinds = [
        (WorkerTaskClass::Workflow, DeploymentTaskQueueType::Workflow),
        (WorkerTaskClass::Activity, DeploymentTaskQueueType::Activity),
        (WorkerTaskClass::Nexus, DeploymentTaskQueueType::Nexus),
    ];
    for on_home in [false, true] {
        for (registered, (_, queue_type)) in kinds.into_iter().enumerate() {
            for (polled, (kind, _)) in kinds.into_iter().enumerate() {
                let cluster = Cluster::new();
                let mut poll = cluster.registration("b", "q");
                poll.task_queue_type = queue_type;
                let home = &cluster.home.registry;
                home.register_polled_deployment(poll).await.unwrap();
                let node = if on_home { home } else { &cluster.serving };
                record_poll(node, cluster.ns, "b", "q", kind);
                assert_eq!(
                    cluster.delete("b").await.is_err(),
                    registered == polled,
                    "{on_home} {queue_type:?} {kind:?}"
                );
            }
        }
    }
}

/// A home answers for all the versions that it is asked about from one reading.
#[test]
fn one_reading_finds_every_build_with_a_recent_poll_that_counts() {
    let cluster = Cluster::new();
    let (home, ns) = (&cluster.home.registry, cluster.ns);
    record_poll(home, ns, "old", "q", WorkerTaskClass::Workflow);
    cluster.clock.advance(ACTIVE_POLLER_WINDOW);
    record_poll(home, ns, "workflow", "q", WorkerTaskClass::Workflow);
    record_poll(home, ns, "nexus", "q", WorkerTaskClass::Nexus);
    record_poll(home, ns, "both", "q", WorkerTaskClass::Workflow);
    record_poll(home, ns, "both", "q", WorkerTaskClass::Nexus);
    record_poll(home, ns, "activity", "q", WorkerTaskClass::Activity);
    record_poll(home, ns, "other queue", "p", WorkerTaskClass::Workflow);
    record_poll(home, ns, "not asked", "q", WorkerTaskClass::Workflow);
    record_poll(
        home,
        NamespaceId::new(),
        "other namespace",
        "q",
        WorkerTaskClass::Workflow,
    );

    let asked = [
        "old",
        "workflow",
        "nexus",
        "both",
        "activity",
        "other queue",
        "other namespace",
    ];
    let queue = |task_queue_type| VersionTaskQueue {
        name: "q".into(),
        task_queue_type,
    };
    let polled = |deployment: &str| {
        let polled = home.builds_polled_here(
            ns,
            &DeploymentName(deployment.into()),
            &asked.map(|build| BuildId(build.into())).into(),
            &[
                queue(DeploymentTaskQueueType::Workflow),
                queue(DeploymentTaskQueueType::Nexus),
            ]
            .into(),
            home.now(),
        );
        polled.into_iter().map(|build| build.0).collect::<Vec<_>>()
    };
    // A poll exactly one window old still counts.
    assert_eq!(polled(DEPLOYMENT), ["both", "nexus", "old", "workflow"]);
    cluster.clock.advance(Duration::NANOSECOND);
    assert_eq!(polled(DEPLOYMENT), ["both", "nexus", "workflow"]);
    assert!(polled("another deployment").is_empty());
}

#[tokio::test]
async fn eviction_passes_over_versions_that_are_or_may_be_polled_elsewhere() {
    for add in ["create", "poll", "route"] {
        let cluster = Cluster::new();
        cluster.fill().await;
        let home = &cluster.home.registry;
        record_poll(home, cluster.ns, "b0", "q0", WorkerTaskClass::Workflow);
        let result = |cluster: &Cluster| {
            let (serving, ns) = (cluster.serving.clone(), cluster.ns);
            let poll = cluster.registration("new", "q");
            async move {
                match add {
                    "create" => {
                        let create = create_version_cmd(ns, DEPLOYMENT, "new", "version-request");
                        serving.create_version(create).await
                    }
                    "poll" => serving.register_polled_deployment(poll).await,
                    _ => {
                        let mut current = set_current_cmd(ns, DEPLOYMENT, Some("new"), None);
                        current.allow_no_pollers = true;
                        serving.set_current_version(current).await.map(drop)
                    }
                }
            }
        };

        cluster.home.silent.store(true, Ordering::SeqCst);
        let before = cluster.record().await;
        let error = result(&cluster).await.unwrap_err();
        assert!(
            error.to_string().contains("maximum number of versions"),
            "{error}"
        );
        assert_eq!(cluster.record().await, before);

        cluster.home.silent.store(false, Ordering::SeqCst);
        cluster.home.asked.lock().unwrap().clear();
        result(&cluster).await.unwrap();
        let after = cluster.record().await;
        assert_eq!(after.versions.len(), MAX_VERSIONS_PER_DEPLOYMENT);
        for (build, kept) in [("b0", true), ("b1", false), ("b2", true), ("new", true)] {
            assert_eq!(
                after.versions.contains_key(&BuildId(build.into())),
                kept,
                "{add} {build}"
            );
        }
        // One question covers every version that could go.
        let asked = cluster.home.asked.lock().unwrap();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].0.len(), MAX_VERSIONS_PER_DEPLOYMENT);
    }
}

#[tokio::test]
async fn a_query_pinned_to_a_drained_version_goes_on_unless_every_node_says_no() {
    let cluster = Cluster::new();
    let poll = cluster.registration("b", "q");
    let home = &cluster.home.registry;
    home.register_polled_deployment(poll).await.unwrap();
    cluster
        .serving
        .apply_version_drainage(
            cluster.ns,
            DeploymentName(DEPLOYMENT.into()),
            BuildId("b".into()),
            VersionDrainageStatus::Drained,
        )
        .await
        .unwrap();
    let queue = TaskQueueName("q".into());
    let refused = || async {
        cluster
            .serving
            .pinned_query_is_blackholed(cluster.ns, &queue, DEPLOYMENT, "b")
            .await
            .unwrap()
    };

    assert!(refused().await);
    // An activity worker can't answer a query.
    record_poll(home, cluster.ns, "b", "q", WorkerTaskClass::Activity);
    assert!(refused().await);
    cluster.home.silent.store(true, Ordering::SeqCst);
    assert!(!refused().await);
    cluster.home.silent.store(false, Ordering::SeqCst);
    record_poll(home, cluster.ns, "b", "q", WorkerTaskClass::Workflow);
    assert!(!refused().await);
}
