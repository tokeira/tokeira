//! While nodes of 0.9.1 may be left, the registry stores each deployment as
//! 0.9.1 stores it, answers from those fields, and refuses only the changes that
//! they can't hold.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_storage::{
    SharedForms, SharedFormsHandle, UpgradeNotFinished,
    dsql::codec::{
        decode_listed_worker_deployment, decode_worker_deployment, encode_worker_deployment,
    },
    previous_release as then,
};

use tokeira_kernel::VersionTarget;
use tokeira_types::{QueueKey, TaskKind};
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;
use crate::runtime::workflow_task::{
    resolve_workflow_task_target_version, routed_activity_queue, routing_config_target,
    tests::open_state,
};

const REFUSED: RegistryError = RegistryError::UpgradeNotFinished(UpgradeNotFinished);
const BINARY: &[u8] = &[0xff, 0xfe];
const BUILDS: [&str; 3] = ["A", "B", "C"];
const QUEUES: [&str; 3] = ["x", "y", "z"];

/// One node of this release, which writes the deployment "d".
struct Node {
    registry: DeploymentRegistry,
    store: Arc<InMemoryStore>,
    forms: SharedFormsHandle,
    ns: NamespaceId,
}

#[derive(Clone, Copy, Debug)]
enum Call {
    Poll(&'static str, &'static str),
    PollActivity(&'static str, &'static str),
    Current(Option<&'static str>),
    Ramp(Option<&'static str>, u8),
    Delete(&'static str),
}

impl Node {
    fn new(forms: SharedForms) -> Self {
        Self::over(Arc::default(), NamespaceId::new(), forms)
    }

    fn over(store: Arc<InMemoryStore>, ns: NamespaceId, forms: SharedForms) -> Self {
        let forms = SharedFormsHandle::new(forms);
        let registry = registry_for_store_at(store.clone(), OffsetDateTime::UNIX_EPOCH)
            .with_shared_forms(forms.clone());
        Self {
            registry,
            store,
            forms,
            ns,
        }
    }

    async fn record(&self) -> StoredWorkerDeployment {
        self.store
            .load_deployment(&deployment_key(self.ns, "d"))
            .await
            .unwrap()
            .unwrap()
    }

    /// A node of 0.9.1 reads the deployment and writes it back unchanged.
    async fn older_write(&self) {
        let record = self.record().await;
        let bytes = encode_worker_deployment(&record).unwrap();
        let theirs = then::decode_worker_deployment(&bytes).unwrap();
        let bytes = then::encode_worker_deployment(&theirs).unwrap();
        let back = decode_worker_deployment(&bytes).unwrap();
        let written = self.store.put_deployment(back, Some(record.conflict_token));
        assert!(matches!(
            written.await.unwrap(),
            DeploymentCasResult::Applied { .. }
        ));
    }

    async fn call(&self, call: Call) -> Result<(), RegistryError> {
        let (registry, ns) = (&self.registry, self.ns);
        match call {
            Call::Poll(build, queue) | Call::PollActivity(build, queue) => {
                let kind = match call {
                    Call::Poll(..) => DeploymentTaskQueueType::Workflow,
                    _ => DeploymentTaskQueueType::Activity,
                };
                registry
                    .register_polled_deployment(register_polled_cmd(ns, "d", build, queue, kind))
                    .await
            }
            Call::Current(build) => registry
                .set_current_version(set_current_cmd(ns, "d", build, None))
                .await
                .map(drop),
            Call::Ramp(build, percentage) => registry
                .set_ramping_version(set_ramping_cmd(ns, "d", build, percentage.into(), None))
                .await
                .map(drop),
            Call::Delete(build) => registry
                .delete_version(delete_version_cmd(ns, "d", Some(build), "", true))
                .await
                .map(drop),
        }
    }

    async fn calls(&self, calls: &[Call]) {
        for call in calls {
            self.call(*call).await.unwrap();
        }
    }

    async fn metadata(&self, build: &str, codec: &[u8]) -> Result<(), RegistryError> {
        let mut cmd = metadata_cmd(self.ns, "d", Some(build), "");
        cmd.upsert_entries.insert("note".into(), payload(codec));
        self.registry.update_version_metadata(cmd).await.map(drop)
    }

    /// The build that each queue's next workflow task goes to, for a workflow
    /// that a ramp of 10% takes and for one that it doesn't.
    async fn choices(&self) -> Vec<Option<WorkerDeploymentVersionRef>> {
        let record = self.record().await;
        let choose = |queue: &&str| {
            let queue = VersionTaskQueue {
                name: (*queue).into(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            };
            let config = queue_routing(std::slice::from_ref(&record), &queue).unwrap_or_default();
            ["wf-1", "wf-3"].map(|id| routing_config_target(&config, &WorkflowId(id.into())))
        };
        QUEUES.iter().flat_map(choose).collect()
    }

    /// A run that this workflow's next task would now move to a version.
    async fn takes(&self, workflow: &'static str, queue: &'static str) -> Option<Run> {
        let listing = self.registry.routing_snapshot(self.ns).await.unwrap();
        let state = open_state(workflow.into(), None);
        let target = resolve_workflow_task_target_version(&listing.workflow_routing(queue), &state);
        Some(Run {
            workflow,
            queue,
            version: target.deployment_version?,
            revision: target.revision_number,
        })
    }

    /// Where the next workflow task of `run` goes, still on its way to its
    /// version, and once more after a failed first task there.
    async fn workflow_task(&self, run: &Run) -> [Option<WorkerDeploymentVersionRef>; 2] {
        let listing = self.registry.routing_snapshot(self.ns).await.unwrap();
        let routing = listing.workflow_routing(run.queue);
        run.states()
            .map(|state| resolve_workflow_task_target_version(&routing, &state).deployment_version)
    }

    /// Where an activity of `run` on each queue goes, and the revision of the
    /// queue's own choice.
    async fn activities(&self, run: &Run) -> Vec<(Option<BuildId>, i64)> {
        let listing = self.registry.routing_snapshot(self.ns).await.unwrap();
        let [moving, _] = run.states();
        let choose = |queue: &&str| {
            let key = QueueKey {
                namespace_id: self.ns,
                task_queue: TaskQueueName((*queue).into()),
                task_kind: TaskKind::Activity,
                deployment: None,
                build_id: None,
            };
            let (key, _) = routed_activity_queue(&listing, &moving, key);
            let own = resolve_workflow_task_target_version(
                &listing.activity_routing(queue),
                &open_state(run.workflow.into(), None),
            );
            (
                key.build_id.map(|build| BuildId(build.0)),
                own.revision_number,
            )
        };
        QUEUES.iter().map(choose).collect()
    }
}

/// An auto-upgrade run with the revision of the routing that moved it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Run {
    workflow: &'static str,
    /// Its workflow task queue.
    queue: &'static str,
    version: WorkerDeploymentVersionRef,
    revision: i64,
}

impl Run {
    fn states(&self) -> [tokeira_kernel::WorkflowState; 2] {
        let state = |version, version_transition| {
            let info = tokeira_kernel::WorkflowVersioningInfo {
                behavior: tokeira_kernel::VersioningBehavior::AutoUpgrade,
                deployment_version: version,
                version_transition,
                revision_number: self.revision,
                ..Default::default()
            };
            open_state(self.workflow.into(), Some(info))
        };
        let moving = VersionTarget::Deployment(self.version.clone());
        [
            state(None, Some(moving)),
            state(Some(self.version.clone()), None),
        ]
    }
}

/// A payload that an SDK's codec marks with bytes of its own.
fn payload(codec: &[u8]) -> Payload {
    Payload {
        data: br#"{"scale_up_backlog_threshold":1}"#.to_vec(),
        metadata: BTreeMap::from([
            ("encoding".to_owned(), b"json/plain".to_vec()),
            ("codec".to_owned(), codec.to_vec()),
        ]),
        external_payloads: Vec::new(),
    }
}

/// 0.9.1 reads all that is stored, and would store the same bytes.
fn assert_plain(record: &StoredWorkerDeployment, label: &str) {
    let bytes = encode_worker_deployment(record).unwrap();
    let theirs = then::decode_worker_deployment(&bytes).unwrap();
    assert_eq!(
        then::encode_worker_deployment(&theirs).unwrap(),
        bytes,
        "{label}"
    );
}

fn has_suffix(record: &StoredWorkerDeployment) -> bool {
    !record.queue_routing.is_empty() || record.public_conflict_token.is_some()
}

#[tokio::test]
async fn binary_version_metadata_waits() {
    let group = |scaler: bool, codec: &[u8]| {
        let mut group = scaling_group("aws-lambda", "no-sync");
        if scaler {
            // Two groups of one version can't serve the same task type.
            group.task_queue_types = vec![DeploymentTaskQueueType::Activity];
            group.scaler.as_mut().unwrap().details = Some(payload(codec));
        } else {
            group.provider.as_mut().unwrap().details = Some(payload(codec));
        }
        group
    };
    let update = |node: &Node, build: &str, request: &str, scaler: bool, codec: &[u8]| {
        let mut cmd = compute_update_cmd(node.ns, "d", Some(build), request);
        cmd.updates.insert(
            format!("group-{scaler}"),
            ComputeConfigScalingGroupUpdate {
                scaling_group: group(scaler, codec),
                update_mask: Vec::new(),
            },
        );
        cmd
    };
    let create = |node: &Node, build: &str, codec: &[u8]| {
        let mut cmd = create_version_cmd(node.ns, "d", build, build);
        cmd.compute_config.scaling_groups = BTreeMap::from([("g".into(), group(false, codec))]);
        cmd
    };
    for forms in [SharedForms::Previous, SharedForms::Current] {
        let node = Node::new(forms);
        node.calls(&[Call::Poll("A", "x")]).await;
        for (label, codec) in [("binary", BINARY), ("text", b"json/plain")] {
            for call in 0..4 {
                let before = node.record().await;
                let registry = &node.registry;
                let answer = match call {
                    0 => registry.create_version(create(&node, label, codec)).await,
                    1 => node.metadata("A", codec).await,
                    _ => {
                        let request = format!("{label}-{call}");
                        let cmd = update(&node, "A", &request, call == 3, codec);
                        registry.update_compute_config(cmd).await
                    }
                };
                if forms == SharedForms::Previous && codec == BINARY {
                    assert_eq!(answer, Err(REFUSED), "{call}");
                    assert_eq!(node.record().await, before, "{call}");
                } else {
                    assert_eq!(answer, Ok(()), "{label} {call} {forms:?}");
                    assert_ne!(node.record().await, before, "{label} {call}");
                }
            }
        }
    }

    // A request that is wrong for another reason hears that reason, and a
    // repeated one gets the answer of the first.
    let node = Node::new(SharedForms::Previous);
    node.calls(&[Call::Poll("A", "x")]).await;
    let registry = &node.registry;
    let accepted = update(&node, "A", "accepted", false, b"json/plain");
    registry.update_compute_config(accepted).await.unwrap();
    assert_eq!(
        registry.create_version(create(&node, "A", BINARY)).await,
        Err(RegistryError::AlreadyExists)
    );
    assert_eq!(
        node.metadata("gone", BINARY).await,
        Err(RegistryError::NotFound)
    );
    for (build, request, expected) in [
        ("gone", "another", Err(RegistryError::NotFound)),
        ("A", "accepted", Ok(())),
    ] {
        let cmd = update(&node, build, request, false, BINARY);
        assert_eq!(registry.update_compute_config(cmd).await, expected);
    }
    let mut invalid = update(&node, "A", "invalid", false, BINARY);
    invalid.updates.get_mut("group-false").unwrap().update_mask = vec!["unknown".into()];
    assert!(matches!(
        registry.update_compute_config(invalid).await,
        Err(RegistryError::InvalidArgument(_))
    ));
}

#[tokio::test]
async fn a_ramp_that_leaves_a_share_behind_waits() {
    for forms in [SharedForms::Previous, SharedForms::Current] {
        let node = Node::new(forms);
        node.calls(&[
            Call::Poll("C", "x"),
            Call::Poll("C", "y"),
            Call::Poll("A", "x"),
            Call::Poll("B", "x"),
            Call::Poll("B", "y"),
            Call::Current(Some("C")),
            Call::Ramp(None, 10),
        ])
        .await;
        // The second build would be created by the call.
        for build in ["A", "new"] {
            let before = node.record().await;
            let mut cmd = set_ramping_cmd(node.ns, "d", Some(build), 20.0, None);
            cmd.allow_no_pollers = true;
            let answer = node.registry.set_ramping_version(cmd).await;
            if forms == SharedForms::Previous {
                assert_eq!(answer.unwrap_err(), REFUSED, "{build}");
                assert_eq!(node.record().await, before, "{build}");
            } else {
                answer.unwrap();
                node.calls(&[Call::Ramp(None, 10)]).await;
            }
        }
        // A request that is wrong for another reason hears that reason.
        let old_token = Some(ConflictToken::from_generation(1));
        for (build, token, expected) in [
            ("A", old_token, "conflict token mismatch"),
            ("gone", None, "not found in Worker Deployment"),
            ("C", None, "is already current"),
        ] {
            let cmd = set_ramping_cmd(node.ns, "d", Some(build), 20.0, token);
            let error = node.registry.set_ramping_version(cmd).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
        node.calls(&[
            Call::Ramp(Some("B"), 20),
            Call::Ramp(None, 10),
            Call::Ramp(None, 0),
            Call::Ramp(Some("A"), 20),
        ])
        .await;
    }
}

#[tokio::test]
async fn going_back_to_a_version_never_waits() {
    let node = Node::new(SharedForms::Previous);
    node.calls(&[
        Call::Poll("C", "x"),
        Call::Poll("C", "y"),
        Call::Poll("A", "x"),
        Call::Current(Some("C")),
        Call::Ramp(None, 10),
        Call::Current(Some("A")),
        Call::Current(Some("C")),
    ])
    .await;
}

#[tokio::test]
async fn a_poll_writes_no_suffix() {
    for forms in [SharedForms::Previous, SharedForms::Current] {
        let node = Node::new(forms);
        let created = create_cmd(node.ns, "d", "create");
        node.registry.create_deployment(created).await.unwrap();
        let mut writes = 0;
        for call in [
            Some(Call::Poll("A", "x")),
            Some(Call::Poll("A", "x")),
            Some(Call::Poll("B", "y")),
            None,
            Some(Call::Current(Some("A"))),
            Some(Call::Ramp(Some("B"), 20)),
            Some(Call::Ramp(None, 0)),
            Some(Call::Delete("B")),
        ] {
            let before = node.record().await;
            if let Some(call) = call {
                node.call(call).await.unwrap();
            } else {
                let manager = Some(NewManagerIdentity::SelfIdentity);
                let cmd = set_manager_cmd(node.ns, "d", manager, None, "operator-a");
                node.registry.set_manager(cmd).await.unwrap();
            }
            let record = node.record().await;
            writes += usize::from(record != before);
            if forms == SharedForms::Previous {
                assert_plain(&record, &format!("{call:?}"));
            } else {
                assert!(has_suffix(&record), "{call:?}");
            }
        }
        // The second poll is a repeat, as a worker's next polls all are.
        assert_eq!(writes, 7);
    }
}

#[tokio::test]
async fn the_returned_token_opens_the_next_write() {
    let node = Node::new(SharedForms::Previous);
    let (registry, ns) = (&node.registry, node.ns);
    let created = registry.create_deployment(create_cmd(ns, "d", "create"));
    let created = created.await.unwrap().conflict_token;
    let manager = |identity, token| set_manager_cmd(ns, "d", Some(identity), token, "operator-a");
    let cmd = manager(NewManagerIdentity::SelfIdentity, Some(created));
    let managed = registry.set_manager(cmd).await.unwrap().conflict_token;
    // A version's own writes change the token too, as in 0.9.1.
    node.calls(&[Call::Poll("A", "x"), Call::Poll("B", "x")])
        .await;
    let cmd = set_current_cmd(ns, "d", Some("A"), Some(managed));
    assert_eq!(
        registry.set_current_version(cmd).await.unwrap_err(),
        RegistryError::FailedPrecondition("conflict token mismatch".into())
    );
    let described = registry.describe_deployment(deployment_key(ns, "d")).await;
    let described = described.unwrap().conflict_token;
    let cmd = set_current_cmd(ns, "d", Some("A"), Some(described));
    let current = registry.set_current_version(cmd).await.unwrap();
    let cmd = set_ramping_cmd(ns, "d", Some("B"), 20.0, Some(current.conflict_token));
    let ramp = registry.set_ramping_version(cmd).await.unwrap();
    assert_eq!(ramp.deployment.conflict_token, ramp.conflict_token);
    let nobody = NewManagerIdentity::ManagerIdentity(String::new());
    let cmd = manager(nobody, Some(ramp.conflict_token));
    let managed = registry.set_manager(cmd).await.unwrap().conflict_token;
    let cmd = set_current_cmd(ns, "d", Some("B"), Some(managed));
    registry.set_current_version(cmd).await.unwrap();
}

/// Another node has seen the end of the upgrade first. A write of this one must
/// not take back what that node stored.
#[tokio::test]
async fn a_suffix_that_is_there_stays() {
    let first = Node::new(SharedForms::Current);
    first
        .calls(&[
            Call::Poll("C", "x"),
            Call::Poll("C", "y"),
            Call::Poll("A", "x"),
            Call::Current(Some("C")),
            Call::Ramp(None, 10),
            Call::Ramp(Some("A"), 20),
        ])
        .await;
    let node = Node::over(first.store.clone(), first.ns, SharedForms::Previous);
    let before = node.record().await;
    let choices = node.choices().await;
    node.calls(&[Call::Poll("B", "z")]).await;
    let after = node.record().await;
    assert_eq!(
        after.public_conflict_token(),
        before.public_conflict_token()
    );
    assert_eq!(after.queue_routing.len(), before.queue_routing.len() + 1);
    for (queue, route) in &before.queue_routing {
        assert_eq!(after.queue_routing.get(queue), Some(route));
    }
    assert_eq!(node.choices().await[..4], choices[..4]);
    // That node's finish holds for the calls that wait as well.
    node.calls(&[Call::Ramp(None, 10), Call::Ramp(Some("A"), 20)])
        .await;
    node.metadata("A", BINARY).await.unwrap();
    assert!(has_suffix(&node.record().await));

    // A token alone, before any worker has polled.
    let first = Node::new(SharedForms::Current);
    let created = first
        .registry
        .create_deployment(create_cmd(first.ns, "d", "create"));
    let token = created.await.unwrap().conflict_token;
    let node = Node::over(first.store.clone(), first.ns, SharedForms::Previous);
    let version = |node: &Node, build| create_version_cmd(node.ns, "d", build, build);
    for (node, build) in [(&first, "A"), (&node, "B")] {
        node.registry
            .create_version(version(node, build))
            .await
            .unwrap();
        assert_eq!(node.record().await.public_conflict_token, Some(token));
    }
}

/// Registry messages and the fields of warnings from the deployment decoder.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let logging = tracing_subscriber::registry().with(log.clone());
        (log, tracing::subscriber::set_default(logging))
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let metadata = event.metadata();
        if metadata.target() == "tokeira_storage::dsql::codec" {
            let mut line = metadata.level().to_string();
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    line.push_str(&format!(" {}={value:?}", field.name()));
                },
            );
            self.0.lock().unwrap().push(line);
        } else if metadata.target() == "tokeira_runtime::deployment_registry" {
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "message" {
                        let line = format!("{} {value:?}", metadata.level());
                        self.0.lock().unwrap().push(line);
                    }
                },
            );
        }
    }
}

const ADDED: &str = "INFO Added queue routing from the deployment's own fields, because its record \
                     had none. This is expected once for each deployment after an upgrade.";
const REBUILT: &str = "WARN Rebuilt queue routing from the deployment's own fields, because its \
                       record has lost it. A queue may have lost a retained ramp. Finish the \
                       rollout before changing routing.";

/// How often the registry has counted lost routes.
fn losses(recorder: &DebuggingRecorder) -> Vec<DebugValue> {
    let metrics = recorder.snapshotter().snapshot().into_vec();
    metrics
        .into_iter()
        .filter(|(key, ..)| key.key().name() == crate::metrics::QUEUE_ROUTING_RESEEDS_TOTAL)
        .map(|(_, _, _, value)| value)
        .collect()
}

#[tokio::test]
async fn routes_that_go_missing_later_are_a_loss() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (log, _logging) = Log::start();
    let node = Node::new(SharedForms::Current);
    node.calls(&[Call::Poll("A", "x"), Call::Current(Some("A"))])
        .await;
    let listed = async || node.registry.routing_snapshot(node.ns).await.unwrap();
    listed().await;
    for (lost, queue) in [(1, "y"), (2, "z")] {
        node.older_write().await;
        assert!(node.record().await.queue_routing.is_empty());
        // A listing without them doesn't make this process forget.
        node.registry.invalidate_routing(node.ns);
        listed().await;
        for build in ["A", "B"] {
            node.calls(&[Call::Poll(build, queue)]).await;
        }
        listed().await;
        assert_eq!(log.lines(), vec![REBUILT; lost]);
    }
    assert_eq!(losses(&recorder), [DebugValue::Counter(2)]);
}

#[tokio::test]
async fn a_first_poll_after_the_finish_adds_the_routes_once() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (log, _logging) = Log::start();
    let node = Node::new(SharedForms::Previous);
    node.calls(&[
        Call::Poll("A", "x"),
        Call::Current(Some("A")),
        Call::Poll("B", "x"),
        Call::Ramp(Some("B"), 20),
        Call::Poll("A", "y"),
    ])
    .await;
    node.older_write().await;
    let before = (node.record().await, node.choices().await);
    assert_plain(&before.0, "the last write before the finish");
    node.forms.finish();
    // The finish alone changes nothing that is stored, and no answer.
    assert_eq!((node.record().await, node.choices().await), before);
    for build in ["A", "B"] {
        node.calls(&[Call::Poll(build, "z")]).await;
        assert_eq!(node.record().await.queue_routing.len(), 3, "{build}");
        assert_eq!(node.choices().await[..4], before.1[..4], "{build}");
    }
    // Nothing was lost.
    assert_eq!(log.lines(), [ADDED]);
    assert!(losses(&recorder).is_empty());
}

/// A store whose next write is listed by the writer's own process before the
/// writer has its answer.
struct ListedInBetween {
    store: Arc<InMemoryStore>,
    writer: std::sync::OnceLock<DeploymentRegistry>,
}

#[async_trait::async_trait]
impl WorkerDeploymentRepository for ListedInBetween {
    async fn load_deployment(
        &self,
        key: &DeploymentKey,
    ) -> anyhow::Result<Option<StoredWorkerDeployment>> {
        self.store.load_deployment(key).await
    }

    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> anyhow::Result<DeploymentCasResult> {
        let namespace = record.namespace_id;
        let written = self.store.put_deployment(record, expected).await?;
        let writer = self.writer.get().expect("the writer is set");
        let listing = writer.routing_snapshot(namespace).await?;
        assert!(
            listing
                .records
                .iter()
                .all(|record| !record.queue_routing.is_empty())
        );
        Ok(written)
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> anyhow::Result<DeploymentCasResult> {
        self.store.delete_deployment(key, expected).await
    }

    async fn count_deployments(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> anyhow::Result<usize> {
        self.store.count_deployments(namespace_id, limit).await
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        self.store
            .list_deployments(namespace_id, after, limit)
            .await
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        self.store.list_all_for_namespace(namespace_id).await
    }
}

/// The routes that the listing shows are the ones that this write has added.
#[tokio::test]
async fn a_listing_before_the_answer_to_the_write_is_no_loss() {
    for call in [Call::Poll("A", "y"), Call::Current(None)] {
        let recorder = DebuggingRecorder::new();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let (log, _logging) = Log::start();
        let node = Node::new(SharedForms::Previous);
        node.calls(&[Call::Poll("A", "x"), Call::Current(Some("A"))])
            .await;
        let between = Arc::new(ListedInBetween {
            store: node.store.clone(),
            writer: std::sync::OnceLock::new(),
        });
        let registry = DeploymentRegistry::with_clock(
            between.clone(),
            WorkerRegistry::default(),
            Arc::new(FixedClock(OffsetDateTime::UNIX_EPOCH)),
        );
        between.writer.set(registry.clone()).unwrap();
        let writer = Node { registry, ..node };
        writer.calls(&[call]).await;
        assert_eq!(log.lines(), [ADDED], "{call:?}");
        assert!(losses(&recorder).is_empty(), "{call:?}");
    }
}

fn call() -> impl Strategy<Value = Call> {
    let build = || prop::sample::select(BUILDS.to_vec());
    let queue = prop::sample::select(QUEUES.to_vec());
    let percentage = prop::sample::select(vec![0_u8, 10, 100]);
    prop_oneof![
        4 => (build(), queue.clone()).prop_map(|(build, queue)| Call::Poll(build, queue)),
        2 => (build(), queue).prop_map(|(build, queue)| Call::PollActivity(build, queue)),
        2 => prop::option::weighted(0.8, build()).prop_map(Call::Current),
        4 => (prop::option::weighted(0.6, build()), percentage)
            .prop_map(|(build, percentage)| Call::Ramp(build, percentage)),
        1 => build().prop_map(Call::Delete),
    ]
}

/// Whether the ramp moves from unversioned workers to a build that lacks a queue
/// of the current version.
fn leaves_a_share_behind(record: &StoredWorkerDeployment, call: Call) -> bool {
    let config = &record.routing_config;
    let (Call::Ramp(Some(build), _), Some(current)) = (call, &config.current_version) else {
        return false;
    };
    let queues = |build: &BuildId| record.versions.get(build).map(|v| &v.polled_task_queues);
    let target = BuildId(build.into());
    config.ramping_to_unversioned
        && current.build_id != target
        && queues(&target)
            .zip(queues(&current.build_id))
            .is_some_and(|(ramp, current)| current.iter().any(|queue| !ramp.contains(queue)))
}

/// Runs that a ramp has taken go back to the current version when the ramp ends
/// or moves to a build that doesn't serve their queue, and the operator can then
/// stop the build that it left.
#[tokio::test]
async fn a_run_that_a_ramp_had_taken_leaves_with_the_ramp() {
    let current = vec![Some("C".to_owned()); 3];
    for forms in [SharedForms::Previous, SharedForms::Current] {
        for end in [Call::Ramp(None, 0), Call::Ramp(Some("A"), 10)] {
            let node = Node::new(forms);
            node.calls(&[
                Call::Poll("C", "x"),
                Call::PollActivity("C", "x"),
                Call::Poll("B", "x"),
                Call::PollActivity("B", "x"),
                Call::Poll("A", "y"),
                Call::Current(Some("C")),
                Call::Ramp(Some("B"), 10),
            ])
            .await;
            let run = node.takes("wf-3", "x").await.unwrap();
            assert_eq!((run.version.build_id.as_str(), run.revision), ("B", 2));
            node.calls(&[end]).await;
            let label = format!("{forms:?} {end:?}");
            for after in ["the end", "the finish", "the next write"] {
                match after {
                    "the finish" => {
                        node.forms.finish();
                    }
                    "the next write" => node.calls(&[Call::Poll("A", "z")]).await,
                    _ => {}
                }
                let [moving, failed] = node.workflow_task(&run).await;
                let (activity, _) = node.activities(&run).await.swap_remove(0);
                let builds = [moving, failed]
                    .map(|version| version.map(|v| v.build_id))
                    .into_iter()
                    .chain([activity.map(|build| build.0)]);
                assert_eq!(builds.collect::<Vec<_>>(), current, "{label} after {after}");
            }
        }
    }
}

/// Compare where the next tasks of runs go that have moved before, each with
/// the revision that its own node gave it.
///
/// A deployment with deliveries can keep a run's activity on the run's version:
/// the change that moved the run went out only to the queues of the versions
/// that it named, and the activity's queue wasn't one of them. Without
/// deliveries every change counts for every queue, so the activity follows its
/// queue.
async fn tasks_alike(plain: &Node, full: &Node, runs: &BTreeSet<(Run, Run)>, label: &str) {
    for (by_plain, by_full) in runs {
        let label = format!("{label}: {by_plain:?} {by_full:?}");
        let expected = full.workflow_task(by_full).await;
        assert_eq!(plain.workflow_task(by_plain).await, expected, "{label}");
        let ours = plain.activities(by_plain).await;
        for ((build, _), (with, delivered)) in ours.iter().zip(full.activities(by_full).await) {
            let stays = with
                .as_ref()
                .is_some_and(|b| b.0 == by_full.version.build_id);
            assert!(
                *build == with || (stays && delivered < by_full.revision),
                "{label}: {build:?} {with:?}"
            );
        }
    }
}

async fn route_alike(calls: Vec<Call>) {
    let (plain, full) = (
        Node::new(SharedForms::Previous),
        Node::new(SharedForms::Current),
    );
    let mut runs = BTreeSet::new();
    let start = [Call::Poll("A", "x"), Call::Current(Some("A"))];
    for call in start.into_iter().chain(calls) {
        let mut answer = plain.call(call).await;
        if answer == Err(REFUSED) {
            for node in [&plain, &full] {
                node.calls(&[Call::Ramp(None, 0)]).await;
            }
            assert_eq!(plain.choices().await, full.choices().await, "{call:?}");
            answer = plain.call(call).await;
            assert_eq!(answer, Ok(()));
        }
        assert_eq!(full.call(call).await, answer, "{call:?}");
        assert_eq!(plain.choices().await, full.choices().await, "{call:?}");
        assert!(!has_suffix(&plain.record().await));
        tasks_alike(&plain, &full, &runs, &format!("{call:?}")).await;
        for (workflow, queue) in [("wf-3", "x"), ("wf-3", "y"), ("wf-1", "x")] {
            let taken = plain.takes(workflow, queue).await;
            runs.extend(taken.zip(full.takes(workflow, queue).await));
        }
    }
    plain.forms.finish();
    tasks_alike(&plain, &full, &runs, "the finish").await;
    for node in [&plain, &full] {
        node.calls(&[Call::Poll("C", "z")]).await;
    }
    assert_eq!(plain.choices().await, full.choices().await);
    tasks_alike(&plain, &full, &runs, "the first write after the finish").await;
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Call(Call),
    /// Metadata that isn't text, for one build.
    Binary(&'static str),
    OlderWrite,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        5 => call().prop_map(Step::Call),
        1 => prop::sample::select(BUILDS.to_vec()).prop_map(Step::Binary),
        2 => Just(Step::OlderWrite),
    ]
}

async fn stays_readable(steps: Vec<Step>, finish_at: usize) {
    let node = Node::new(SharedForms::Previous);
    node.calls(&[Call::Poll("A", "x"), Call::Current(Some("A"))])
        .await;
    for (index, step) in steps.into_iter().enumerate() {
        if index == finish_at {
            node.forms.finish();
        }
        let finished = index >= finish_at;
        let before = node.record().await;
        match step {
            Step::Call(call) => {
                let refused = node.call(call).await == Err(REFUSED);
                let waits = !finished && leaves_a_share_behind(&before, call);
                assert_eq!(refused, waits, "{call:?}");
            }
            Step::Binary(build) => {
                let expected = if !before.versions.contains_key(&BuildId(build.into())) {
                    Err(RegistryError::NotFound)
                } else if finished {
                    Ok(())
                } else {
                    Err(REFUSED)
                };
                assert_eq!(node.metadata(build, BINARY).await, expected);
            }
            // The upgrade finishes only when no older node is left.
            Step::OlderWrite if finished => {}
            Step::OlderWrite => {
                node.older_write().await;
                let mut after = node.record().await;
                assert_ne!(after.conflict_token, before.conflict_token);
                after.conflict_token = before.conflict_token;
                assert_eq!(after, before);
            }
        }
        let record = node.record().await;
        if !finished {
            assert_plain(&record, &format!("{step:?}"));
        }
        let bytes = encode_worker_deployment(&record).unwrap();
        assert_eq!(decode_worker_deployment(&bytes).unwrap(), record);
    }
}

fn block_on(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(test);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// A deployment without the suffix routes like one with it.
    #[test]
    fn a_deployment_without_the_suffix_routes_like_one_with_it(
        calls in prop::collection::vec(call(), 1..32),
    ) {
        block_on(route_alike(calls));
    }

    // Feature: online-upgrades, Property 6
    /// 0.9.1 reads every deployment that is stored before the finish and gives it
    /// back whole, and neither change that it can't read is accepted until then.
    #[test]
    fn a_deployment_stays_readable_until_the_upgrade_is_finished(
        steps in prop::collection::vec(step(), 1..32),
        finish_at in 0..32_usize,
    ) {
        block_on(stays_readable(steps, finish_at));
    }
}

struct LaterDeployment {
    store: Arc<InMemoryStore>,
    bytes: Vec<u8>,
}

#[async_trait::async_trait]
impl WorkerDeploymentRepository for LaterDeployment {
    async fn load_deployment(
        &self,
        key: &DeploymentKey,
    ) -> anyhow::Result<Option<StoredWorkerDeployment>> {
        if key.deployment_name.0 == "later" {
            return decode_worker_deployment(&self.bytes).map(Some);
        }
        self.store.load_deployment(key).await
    }

    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> anyhow::Result<DeploymentCasResult> {
        assert_ne!(record.name.0, "later");
        self.store.put_deployment(record, expected).await
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> anyhow::Result<DeploymentCasResult> {
        assert_ne!(key.deployment_name.0, "later");
        self.store.delete_deployment(key, expected).await
    }

    async fn count_deployments(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> anyhow::Result<usize> {
        Ok(self
            .list_deployments(namespace_id, None, limit)
            .await?
            .len())
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        let mut records = self
            .store
            .list_deployments(namespace_id, after, limit)
            .await?;
        let later = decode_listed_worker_deployment(&self.bytes)?;
        if later.namespace_id == namespace_id && after.is_none_or(|name| *name < later.name) {
            records.push(later);
        }
        records.truncate(limit);
        Ok(records)
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        self.list_deployments(namespace_id, None, usize::MAX).await
    }
}

#[tokio::test]
async fn a_later_suffix_keeps_both_deployments_in_a_cold_listing() {
    let (log, _logging) = Log::start();
    let node = Node::new(SharedForms::Previous);
    node.calls(&[Call::Poll("A", "x"), Call::Current(Some("A"))])
        .await;
    let ns = node.ns;
    let other = Node::over(Arc::default(), ns, SharedForms::Previous);
    other
        .calls(&[Call::Poll("C", "y"), Call::Current(Some("C"))])
        .await;
    let mut later = other.record().await;
    later.name = DeploymentName("later".into());
    let mut bytes = encode_worker_deployment(&later).unwrap();
    bytes.extend([3, 42]);
    let repository = Arc::new(LaterDeployment {
        store: node.store.clone(),
        bytes: bytes.clone(),
    });
    let registry = DeploymentRegistry::with_clock(
        repository.clone(),
        WorkerRegistry::default(),
        Arc::new(FixedClock(OffsetDateTime::UNIX_EPOCH)),
    );
    let node = Node { registry, ..node };
    assert_eq!(node.takes("wf", "x").await.unwrap().version.build_id, "A");
    assert_eq!(node.takes("wf", "y").await.unwrap().version.build_id, "C");
    node.calls(&[Call::Poll("B", "x"), Call::Current(Some("B"))])
        .await;
    assert_eq!(node.takes("wf", "x").await.unwrap().version.build_id, "B");
    let page = node
        .registry
        .list_deployments(list_cmd(ns, 10, String::new()))
        .await
        .unwrap();
    assert_eq!(
        page.deployments
            .iter()
            .map(|d| d.name.0.as_str())
            .collect::<Vec<_>>(),
        ["d", "later"]
    );
    assert!(
        repository
            .load_deployment(&deployment_key(ns, "later"))
            .await
            .is_err()
    );
    assert_eq!(repository.bytes, bytes);
    let warnings = || {
        log.lines()
            .into_iter()
            .filter(|line| line.starts_with("WARN") && line.contains("deployment=later"))
            .collect::<Vec<_>>()
    };
    assert_eq!(warnings().len(), 1, "{:?}", log.lines());
    assert!(warnings()[0].contains(&format!("namespace={ns:?}")));
    let suffix = bytes.len() - 2;
    bytes[suffix] += 1;
    for _ in 0..2 {
        decode_listed_worker_deployment(&bytes).unwrap();
    }
    assert_eq!(warnings().len(), 2);
}
