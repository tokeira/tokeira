//! A start's first workflow task reaches the worker that publication would
//! choose, whether or not a poll of another version is already waiting.
//!
//! Every case drives a whole runtime over one store and one deployment
//! registry. Time is paused, so a routing answer stays in memory for exactly as
//! long as a case says. A started run's transition count tells the two paths
//! apart: a start that hands its first task to a waiting poll commits once, and
//! a published task is started by a second commit.

use super::{
    discovery_tests,
    repair_tests::{Point, Repo},
    tests::sample_start_request,
    workflow_task::prepared_tests::GatedDeployments,
    *,
};
use crate::deployment_registry::{
    ROUTING_CACHE_TTL, RegisterPolledDeployment, SetCurrent, SetRamping,
};
use std::sync::atomic::Ordering;
use tokeira_kernel::{
    HistoryEventKind, StickySpec, VersioningBehavior, VersioningOverride,
    WorkerDeploymentVersionRef, WorkflowTaskType,
};
use tokeira_storage::{DeploymentName, DeploymentTaskQueueType, InMemoryStore};
use tokeira_types::WorkflowId;
use tokio::task::JoinHandle;

pub(super) const DEPLOYMENT: &str = "orders";
const PARKED: std::time::Duration = std::time::Duration::from_secs(60);
const HANDED_OVER: u64 = 1;
const PUBLISHED: u64 = 2;

pub(super) type Poll = JoinHandle<Result<Option<StartedWorkflowTask>>>;

pub(super) struct Fixture<R = InMemoryStore> {
    pub(super) store: Arc<InMemoryStore>,
    pub(super) runtime: Arc<TokeiraRuntime<R>>,
    registry: DeploymentRegistry,
    pub(super) queue: QueueKey,
}

impl Fixture {
    async fn new() -> Self {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let fixture = Self::over(store.clone(), store, tokeira_clock::system_clock());
        fixture.serve(DeploymentTaskQueueType::Workflow).await;
        fixture
    }
}

impl<R: RunRepository + 'static> Fixture<R> {
    /// A node whose runs are in `store`, which it reaches through `repo`.
    pub(super) fn over(
        store: Arc<InMemoryStore>,
        repo: Arc<R>,
        clock: Arc<dyn tokeira_clock::Clock>,
    ) -> Self {
        let deployments = store.clone();
        Self::with_deployments(store, repo, clock, deployments)
    }

    /// [`Self::over`] for a node that reaches the worker deployments through
    /// `deployments`.
    pub(super) fn with_deployments(
        store: Arc<InMemoryStore>,
        repo: Arc<R>,
        clock: Arc<dyn tokeira_clock::Clock>,
        deployments: Arc<dyn WorkerDeploymentRepository>,
    ) -> Self {
        let runtime = Arc::new(
            discovery_tests::runtime_over(repo, clock)
                .with_worker_deployment_repository(deployments),
        );
        Self {
            registry: runtime.deployment_registry().unwrap(),
            store,
            runtime,
            queue: QueueKey {
                namespace_id: NamespaceId(Uuid::from_u128(1)),
                task_queue: TaskQueueName("start-routing".into()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
        }
    }

    /// Have blue and green poll the queue for one kind of task.
    pub(super) async fn serve(&self, task_queue_type: DeploymentTaskQueueType) {
        for build in ["blue", "green"] {
            self.register(build, task_queue_type).await;
        }
    }

    /// Have `build` poll the queue for one kind of task.
    pub(super) async fn register(&self, build: &str, task_queue_type: DeploymentTaskQueueType) {
        self.registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: self.queue.namespace_id,
                deployment_name: DeploymentName(DEPLOYMENT.into()),
                build_id: tokeira_storage::BuildId(build.into()),
                task_queue: self.queue.task_queue.0.clone(),
                task_queue_type,
                identity: "worker".into(),
            })
            .await
            .unwrap();
    }

    /// Make `build` current, or unversioned workers when `None`, and leave the
    /// new answer in memory as the queue's own traffic would.
    pub(super) async fn set_current(&self, build: Option<&str>) {
        self.registry
            .set_current_version(SetCurrent {
                namespace_id: self.queue.namespace_id,
                deployment_name: DeploymentName(DEPLOYMENT.into()),
                build_id: build.map(|build| tokeira_storage::BuildId(build.into())),
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();
        self.load_routing().await;
    }

    pub(super) async fn set_ramp(&self, build: &str, percentage: f32) {
        self.registry
            .set_ramping_version(SetRamping {
                namespace_id: self.queue.namespace_id,
                deployment_name: DeploymentName(DEPLOYMENT.into()),
                build_id: Some(tokeira_storage::BuildId(build.into())),
                ramping_percentage: percentage,
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();
        self.load_routing().await;
    }

    async fn load_routing(&self) {
        self.registry
            .workflow_task_routing_config(self.queue.namespace_id, &self.queue.task_queue.0)
            .await
            .unwrap();
    }

    pub(super) fn of(&self, build: Option<&str>) -> QueueKey {
        QueueKey {
            deployment: build.map(|_| DeploymentId(DEPLOYMENT.into())),
            build_id: build.map(|build| BuildId(build.into())),
            ..self.queue.clone()
        }
    }

    /// A poll already waiting for `build`'s work, or for unversioned work.
    pub(super) async fn park(&self, build: Option<&str>) -> Poll {
        let (runtime, queue) = (self.runtime.clone(), self.of(build));
        let poll = tokio::spawn(async move {
            runtime
                .poll_workflow_task(queue, WorkerIdentity("worker".into()), PARKED)
                .await
        });
        while !self
            .runtime
            .broker()
            .queues_with_waiters()
            .await
            .contains(&self.of(build))
        {
            tokio::task::yield_now().await;
        }
        poll
    }

    /// The task `build` can take now, without waiting for another.
    pub(super) async fn poll_now(&self, build: Option<&str>) -> Option<StartedWorkflowTask> {
        self.runtime
            .poll_workflow_task(
                self.of(build),
                WorkerIdentity("worker".into()),
                std::time::Duration::from_millis(1),
            )
            .await
            .unwrap()
    }

    pub(super) fn request(&self, workflow: &str) -> StartRequest {
        let mut request = sample_start_request(None, None);
        request.now = self.runtime.clock.now();
        request.namespace_id = self.queue.namespace_id;
        request.task_queue = self.queue.task_queue.clone();
        request.workflow_id = WorkflowId(workflow.into());
        request.run_key =
            RunKey::derive(request.namespace_id, &request.workflow_id, request.run_id);
        request.request.request_id = RequestId(format!("start-{workflow}"));
        request
    }

    pub(super) async fn start(&self, request: StartRequest) -> RunKey {
        let run_key = request.run_key;
        let started = self.runtime.start_workflow(request).await.unwrap();
        assert!(matches!(started, CommitResult::Applied { .. }));
        run_key
    }

    pub(super) async fn state(&self, run_key: RunKey) -> WorkflowState {
        let LoadedRun::Existing(state) = self.store.load_run(run_key).await.unwrap() else {
            panic!("the started run exists");
        };
        state
    }

    /// The first task's Started event without what every start mints afresh: its
    /// request ID, and the size of a history that had not committed yet.
    async fn started_event(&self, run_key: RunKey) -> HistoryEventKind {
        let mut kind = self
            .store
            .read_history_to_end(run_key, 0)
            .await
            .unwrap()
            .into_iter()
            .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskStarted { .. }))
            .expect("the first workflow task has started")
            .kind;
        if let HistoryEventKind::WorkflowTaskStarted {
            request_id,
            history_size_bytes,
            ..
        } = &mut kind
        {
            request_id.clear();
            *history_size_bytes = 0;
        }
        kind
    }

    pub(super) fn cache(&self) -> QueueKey {
        QueueKey {
            task_queue: TaskQueueName("cache".into()),
            ..self.of(Some("blue"))
        }
    }

    /// What blue's worker receives now for the runs that it caches.
    async fn poll_cache(&self) -> Option<WorkflowActivation> {
        let wait = std::time::Duration::from_millis(1);
        self.runtime
            .poll_workflow_activation_within(
                self.cache(),
                Some(self.of(Some("blue"))),
                true,
                WorkerIdentity("worker".into()),
                wait,
                None,
                &|| wait,
                std::future::pending(),
            )
            .await
            .unwrap()
    }

    /// Start a run whose first task blue's worker completes and then keeps in its
    /// cache, with or without a next task.
    pub(super) async fn cache_on_blue(&self, next_task: bool) -> StartedWorkflowTask {
        self.set_current(Some("blue")).await;
        self.start(self.request("cached")).await;
        let task = self.poll_now(Some("blue")).await.expect("first task");
        let alive = self.poll_cache().await;
        assert!(alive.is_none(), "the cache's worker is alive");
        let mut completed = super::completion_inline_tests::completion(&task, false);
        run_by(&mut completed, "blue");
        completed.sticky = Some(StickySpec {
            legacy_deployment: false,
            queue: self.cache().task_queue,
            schedule_to_start_timeout: Duration::seconds(5),
        });
        completed.force_new_workflow_task = next_task;
        self.runtime
            .complete_workflow_task(completed)
            .await
            .unwrap();
        task
    }

    async fn stop(self, parked: impl IntoIterator<Item = Poll>) {
        for poll in parked {
            assert!(
                !poll.is_finished(),
                "a poll of another version stays parked"
            );
            poll.abort();
        }
        discovery_tests::stop(&self.runtime).await;
    }
}

pub(super) async fn delivered(poll: Poll) -> StartedWorkflowTask {
    poll.await
        .unwrap()
        .unwrap()
        .expect("the waiting poll receives the task")
}

/// Report `build` as the version that ran the workflow task, and let the run
/// follow its queue's routing from then on.
pub(super) fn run_by(completed: &mut WorkflowTaskCompletedRequest, build: &str) {
    completed.versioning_behavior = VersioningBehavior::AutoUpgrade;
    completed.worker_deployment_name = Some(DEPLOYMENT.into());
    completed.deployment_version = Some(WorkerDeploymentVersionRef {
        deployment_name: DEPLOYMENT.into(),
        build_id: build.into(),
    });
}

/// Give every task that is ready to run its turn, without moving the clock.
pub(super) async fn settle() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

pub(super) fn build_of(task: &StartedWorkflowTask) -> Option<&str> {
    Some(task.origin.build_id.0.as_str()).filter(|build| !build.is_empty())
}

#[tokio::test(start_paused = true)]
async fn a_start_after_a_cutover_leaves_the_old_workers_poll_waiting() {
    for (before, after) in [
        (None, Some("blue")),
        (Some("blue"), None),
        (Some("blue"), Some("green")),
    ] {
        let f = Fixture::new().await;
        f.set_current(before).await;
        let old = f.park(before).await;
        f.set_current(after).await;

        let run_key = f.start(f.request("cutover")).await;

        let task = f
            .poll_now(after)
            .await
            .unwrap_or_else(|| panic!("{before:?} to {after:?}: the new worker takes the start"));
        assert_eq!(task.run_key, run_key);
        assert_eq!(build_of(&task), after);
        f.stop([old]).await;
    }
}

#[tokio::test(start_paused = true)]
async fn every_client_start_reserves_the_current_versions_poll() {
    for call in [
        "start",
        "terminate-existing",
        "update-with-start",
        "terminate-existing with an update",
    ] {
        let f = Fixture::new().await;
        f.set_current(Some("blue")).await;
        if call.starts_with("terminate-existing") {
            f.start(f.request("client")).await;
            let _incumbent = f.poll_now(Some("blue")).await.expect("incumbent's task");
        }
        let unversioned = f.park(None).await;
        let blue = f.park(Some("blue")).await;
        f.load_routing().await;
        let mut request = f.request("client");
        request.request.request_id = RequestId("second".into());
        let run_key = request.run_key;
        match call {
            "start" => {
                f.start(request).await;
            }
            "terminate-existing" => {
                request.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
                f.runtime.start_workflow_with_policy(request).await.unwrap();
            }
            _ => {
                if call.starts_with("terminate-existing") {
                    request.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
                }
                let update_request = RequestContext::unattributed(request.now);
                f.runtime
                    .execute_multi_operation(
                        request,
                        AdmittedUpdateRequest::new("update", "name", Payloads::default()),
                        update_request,
                        Duration::seconds(1),
                        UpdateWaitPolicy::Admitted,
                        0,
                        false,
                    )
                    .await
                    .unwrap();
            }
        }
        let task = delivered(blue).await;
        assert_eq!(task.run_key, run_key, "{call}");
        assert_eq!(
            f.state(run_key).await.transition_seq.0,
            HANDED_OVER,
            "{call}"
        );
        // The worker that waited receives the update with the task.
        let updates = f.runtime.update_registry().take_task_updates(&task.token);
        assert_eq!(
            updates.len(),
            usize::from(call.contains("update")),
            "{call}"
        );
        f.stop([unversioned]).await;
    }
}

// A start handed to a waiting poll records what the published start records.
#[tokio::test(start_paused = true)]
async fn a_reserved_start_records_what_a_published_one_does() {
    for (current, ramp) in [
        (None, None),
        (Some("blue"), None),
        (Some("blue"), Some("green")),
        (None, Some("green")),
    ] {
        let mut recorded = Vec::new();
        let build = ramp.or(current);
        for parked in [true, false] {
            let f = Fixture::new().await;
            f.set_current(current).await;
            if let Some(ramp) = ramp {
                f.set_ramp(ramp, 100.0).await;
            }
            let (task, commits) = if parked {
                let poll = f.park(build).await;
                f.start(f.request("recorded")).await;
                (delivered(poll).await, HANDED_OVER)
            } else {
                f.start(f.request("recorded")).await;
                (f.poll_now(build).await.expect("published task"), PUBLISHED)
            };
            let state = f.state(task.run_key).await;
            assert_eq!(state.transition_seq.0, commits, "{current:?} {ramp:?}");
            assert_eq!(build_of(&task), build);
            assert_eq!(
                state
                    .versioning_info
                    .as_ref()
                    .and_then(|info| info.version_transition.as_ref())
                    .and_then(|target| target.deployment())
                    .map(|version| version.build_id.as_str()),
                build,
                "the run moves to the version that took its first task"
            );
            recorded.push((
                state.versioning_info,
                state.worker_deployment_name,
                state.pending_workflow_task.map(|pending| {
                    (
                        pending.target_worker_deployment_version_changed,
                        pending.target_version_changed_enabled,
                        pending.target_revision_number,
                        pending.target_deployment_version,
                    )
                }),
                f.started_event(task.run_key).await,
                task.origin,
                task.target_worker_deployment_version_changed,
            ));
            f.stop([]).await;
        }
        assert_eq!(recorded[0], recorded[1], "{current:?} {ramp:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_unversioned_poll_is_reserved_when_no_version_is_current() {
    let f = Fixture::new().await;
    f.load_routing().await;
    let blue = f.park(Some("blue")).await;
    let unversioned = f.park(None).await;
    let run_key = f.start(f.request("unversioned")).await;
    let task = delivered(unversioned).await;
    assert_eq!(task.run_key, run_key);
    let state = f.state(run_key).await;
    assert_eq!(state.transition_seq.0, HANDED_OVER);
    assert_eq!(state.versioning_info, None);
    f.stop([blue]).await;
}

// The ramp splits starts by workflow ID alone: a waiting poll of either side
// changes only how fast a start arrives, never which side it goes to.
#[tokio::test(start_paused = true)]
async fn a_ramp_sends_each_start_to_the_same_side_with_and_without_waiting_polls() {
    const STARTS: usize = 60;
    for current in [None, Some("blue")] {
        let mut sides = Vec::new();
        for parked in [true, false] {
            let f = Fixture::new().await;
            f.set_current(current).await;
            f.set_ramp("green", 10.0).await;
            let mut ramped = std::collections::BTreeSet::new();
            if parked {
                let (mut steady, mut ramping) =
                    (f.park(current).await, f.park(Some("green")).await);
                for index in 0..STARTS {
                    let workflow = format!("ramp-{index}");
                    let run_key = f.start(f.request(&workflow)).await;
                    let task = tokio::select! {
                        task = &mut steady => {
                            steady = f.park(current).await;
                            task
                        }
                        task = &mut ramping => {
                            ramped.insert(workflow);
                            ramping = f.park(Some("green")).await;
                            task
                        }
                    };
                    let task = task.unwrap().unwrap().expect("a waiting poll");
                    assert_eq!(task.run_key, run_key);
                    assert_eq!(f.state(run_key).await.transition_seq.0, HANDED_OVER);
                }
                f.stop([steady, ramping]).await;
            } else {
                for index in 0..STARTS {
                    f.start(f.request(&format!("ramp-{index}"))).await;
                }
                while let Some(task) = f.poll_now(Some("green")).await {
                    ramped.insert(task.workflow_id.0);
                }
                let mut rest = 0;
                while f.poll_now(current).await.is_some() {
                    rest += 1;
                }
                assert_eq!(rest + ramped.len(), STARTS);
                f.stop([]).await;
            }
            assert!(!ramped.is_empty() && ramped.len() < STARTS / 2);
            sides.push(ramped);
        }
        assert_eq!(sides[0], sides[1], "{current:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_pinned_start_reserves_only_its_own_versions_poll() {
    let f = Fixture::new().await;
    f.set_current(Some("blue")).await;
    let unversioned = f.park(None).await;
    let blue = f.park(Some("blue")).await;
    let pinned = |workflow: &str| StartRequest {
        versioning_override: Some(VersioningOverride::Pinned {
            version: WorkerDeploymentVersionRef {
                deployment_name: DEPLOYMENT.into(),
                build_id: "green".into(),
            },
        }),
        ..f.request(workflow)
    };

    let published = f.start(pinned("pinned-published")).await;
    let task = f.poll_now(Some("green")).await.expect("the pinned version");
    assert_eq!(task.run_key, published);

    let green = f.park(Some("green")).await;
    let reserved = f.start(pinned("pinned-reserved")).await;
    assert_eq!(delivered(green).await.run_key, reserved);
    let state = f.state(reserved).await;
    assert_eq!(state.transition_seq.0, HANDED_OVER);
    assert_eq!(
        state.versioning_info,
        f.state(published).await.versioning_info
    );
    assert_eq!(
        f.started_event(reserved).await,
        f.started_event(published).await
    );
    f.stop([unversioned, blue]).await;
}

#[tokio::test(start_paused = true)]
async fn a_start_without_routing_in_memory_reserves_nothing_and_still_arrives() {
    let f = Fixture::new().await;
    f.set_current(Some("blue")).await;
    let unversioned = f.park(None).await;
    let blue = f.park(Some("blue")).await;
    tokio::time::advance(ROUTING_CACHE_TTL).await;

    let run_key = f.start(f.request("unloaded")).await;

    assert_eq!(delivered(blue).await.run_key, run_key);
    assert_eq!(f.state(run_key).await.transition_seq.0, PUBLISHED);
    f.stop([unversioned]).await;
}

// A task waits for a worker, not for the version it was first offered to. The
// queue's old worker may poll first, and must not be given it.
#[tokio::test(start_paused = true)]
async fn a_waiting_task_follows_a_routing_change() {
    for (before, after) in [
        (None, Some("blue")),
        (Some("blue"), None),
        (Some("blue"), Some("green")),
    ] {
        let f = Fixture::new().await;
        f.set_current(before).await;
        let run_key = f.start(f.request("waiting")).await;
        f.set_current(after).await;

        let old = f.poll_now(before).await;
        assert!(
            old.is_none(),
            "{before:?} to {after:?}: the old worker was given the task"
        );
        let task = f
            .poll_now(after)
            .await
            .unwrap_or_else(|| panic!("{before:?} to {after:?}: the new worker takes the task"));
        assert_eq!(task.run_key, run_key);
        assert_eq!(build_of(&task), after);
        f.stop([]).await;
    }
}

// A cached run's next task waits for the worker that holds the cache. Once its
// queue routes to another version the run has to move, so that worker must not
// be given the task (service/matching/task_queue_partition_manager.go:2214-2221
// @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_waiting_sticky_task_follows_a_cutover() {
    for (after, moves) in [("blue", false), ("green", true)] {
        let f = Fixture::new().await;
        let run_key = f.cache_on_blue(true).await.run_key;
        f.set_current(Some(after)).await;

        let cached = f.poll_cache().await;
        assert_eq!(cached.is_none(), moves, "{after}");
        let moved = f.poll_now(Some("green")).await;
        assert_eq!(moved.map(|task| task.run_key), moves.then_some(run_key));
        f.stop([]).await;
    }
}

// A speculative task leaves its worker's cache without the cache's deadline, as
// it does when that worker is away. If no worker of the new version takes it,
// the run's own timer replaces it with an ordinary task.
#[tokio::test(start_paused = true)]
async fn a_moved_speculative_task_is_replaced_when_no_worker_takes_it() {
    let f = Fixture::new().await;
    let task = f.cache_on_blue(false).await;
    let now = OffsetDateTime::now_utc();
    f.runtime
        .update_workflow(
            ExecutionRef {
                namespace_id: f.queue.namespace_id,
                workflow_id: task.workflow_id.clone(),
                run_id: Some(task.run_id),
            },
            AdmittedUpdateRequest::new("update", "name", Payloads::default()),
            RequestContext::unattributed(now),
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await
        .unwrap();
    let pending = f.state(task.run_key).await.pending_workflow_task.unwrap();
    assert_eq!(pending.task_type, WorkflowTaskType::Speculative);
    f.set_current(Some("green")).await;
    assert!(f.poll_cache().await.is_none());

    let (moved, _) = f
        .runtime
        .broker()
        .try_claim_workflow_task(&f.of(Some("green")), task.run_key)
        .await
        .expect("the task waits for green");
    assert_eq!(moved.logical_seq, pending.logical_seq);
    assert_eq!(moved.sticky_deadline, None);

    let replaced = f.park(Some("green")).await;
    assert_eq!(delivered(replaced).await.run_key, task.run_key);
    let started = f.state(task.run_key).await.pending_workflow_task.unwrap();
    assert_eq!(started.task_type, WorkflowTaskType::Normal);
    f.stop([]).await;
}

// The ramp widens while the first change is still being applied. Every task that
// still waits follows the wider ramp at once, and the overtaken work ends
// instead of reading the rest of the runs a second time.
#[tokio::test(start_paused = true)]
async fn a_routing_change_overtakes_the_one_before_it() {
    const STARTS: usize = 40;
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let repo = Arc::new(Repo::with_inner((*store).clone()));
    let f = Fixture::over(store, repo.clone(), tokeira_clock::system_clock());
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.set_current(None).await;
    for index in 0..STARTS {
        f.start(f.request(&format!("ramp-{index}"))).await;
    }

    f.set_current(Some("blue")).await;
    f.set_ramp("green", 25.0).await;
    *repo.observed_loads.lock().unwrap() = Some(Vec::new());
    let reads = || repo.observed_loads.lock().unwrap().as_ref().unwrap().len();
    let (first_reads, resume_first) = repo.pause(Point::Load);
    f.runtime
        .reroute_waiting_workflow_tasks(&f.queue)
        .await
        .unwrap();
    first_reads.await.unwrap();

    f.set_ramp("green", 50.0).await;
    let (second_reads, resume_second) = repo.pause(Point::Load);
    f.runtime
        .reroute_waiting_workflow_tasks(&f.queue)
        .await
        .unwrap();
    second_reads.await.unwrap();
    resume_first.send(()).unwrap();
    settle().await;
    assert_eq!(reads(), 2, "the overtaken change reads no further run");

    resume_second.send(()).unwrap();
    settle().await;
    assert_eq!(reads(), STARTS + 1);
    let ramped = (0..STARTS)
        .filter(|index| ramp::threshold(&format!("ramp-{index}")) <= 50.0)
        .count();
    let mut taken = Vec::new();
    for build in ["green", "blue"] {
        let mut count = 0;
        while f.poll_now(Some(build)).await.is_some() {
            count += 1;
        }
        taken.push(count);
    }
    assert_eq!(taken, [ramped, STARTS - ramped]);
    f.stop([]).await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_direct_query_follows_a_change_of_current() {
    let f = Fixture::new().await;
    f.set_current(Some("blue")).await;
    waiting_query(f, false, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_query_leaves_the_old_sticky_worker_on_cutover() {
    let f = Fixture::new().await;
    waiting_query(f, true, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_pinned_query_keeps_its_worker_on_cutover() {
    let f = Fixture::new().await;
    f.set_current(Some("blue")).await;
    waiting_query(f, false, true).await;
}

async fn waiting_query(f: Fixture, sticky: bool, pinned: bool) {
    let key = if sticky {
        f.cache_on_blue(false).await.run_key
    } else {
        let mut request = f.request("waiting-query");
        if pinned {
            request.versioning_override = Some(VersioningOverride::Pinned {
                version: WorkerDeploymentVersionRef {
                    deployment_name: DEPLOYMENT.into(),
                    build_id: "blue".into(),
                },
            });
        }
        let key = f.start(request).await;
        let first = f.poll_now(Some("blue")).await.unwrap();
        let mut completion = super::completion_inline_tests::completion(&first, false);
        run_by(&mut completion, "blue");
        f.runtime.complete_workflow_task(completion).await.unwrap();
        key
    };
    let state = f.state(key).await;
    assert!(state.pending_workflow_task.is_none());
    assert_eq!(state.sticky.is_some(), sticky);
    let runtime = f.runtime.clone();
    let query = tokio::spawn(async move {
        runtime
            .query_workflow(
                ExecutionRef {
                    namespace_id: state.namespace_id,
                    workflow_id: state.workflow_id,
                    run_id: Some(state.run_id),
                },
                "read".into(),
                Payloads::default(),
                Duration::seconds(10),
            )
            .await
    });
    settle().await;
    assert!(!query.is_finished());
    f.set_current(Some("green")).await;
    f.runtime
        .follow_new_routing(state.namespace_id)
        .await
        .unwrap();
    settle().await;
    if sticky {
        assert!(f.poll_cache().await.is_none());
    }
    let mut received = None;
    for build in ["green", "blue"] {
        let result = f
            .runtime
            .poll_workflow_activation(
                f.of(Some(build)),
                None,
                WorkerIdentity(build.into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
        if let Some(WorkflowActivation::QueryTask(task)) = result {
            assert_eq!(task.run_key, key);
            assert_eq!(task.origin.build_id.0, build);
            assert!(task.sticky_preferred.is_none());
            f.runtime
                .follow_new_routing(state.namespace_id)
                .await
                .unwrap();
            assert!(
                f.runtime
                    .broker()
                    .poll_query_task(
                        &f.of(Some(build)),
                        &WorkerIdentity("other".into()),
                        std::time::Duration::ZERO
                    )
                    .await
                    .is_none()
            );
            task.response_tx
                .send(QueryResult::Completed {
                    result: Payloads::default(),
                })
                .unwrap();
            received = Some(build);
            break;
        }
    }
    let result = query.await.unwrap();
    discovery_tests::stop(&f.runtime).await;
    assert_eq!(
        received,
        Some(if pinned { "blue" } else { "green" }),
        "the caller got {result:?}"
    );
    assert!(matches!(result.unwrap(), QueryResult::Completed { .. }));
}

#[tokio::test(start_paused = true)]
async fn a_late_sticky_query_reset_spares_a_new_cache_on_the_same_worker() {
    let f = Fixture::new().await;
    let first = f.cache_on_blue(false).await;
    let run = first.run_key;
    let before = f.state(run).await;
    let execution = ExecutionRef {
        namespace_id: before.namespace_id,
        workflow_id: before.workflow_id.clone(),
        run_id: Some(before.run_id),
    };
    let query = f.runtime.query_workflow(
        execution.clone(),
        "read".into(),
        Payloads::default(),
        Duration::seconds(15),
    );
    tokio::pin!(query);
    let _held = tokio::select! {
        answer = &mut query => panic!("early answer {answer:?}"),
        claim = async {
            while f.runtime.broker().waiting_query_count().await == 0 {
                tokio::task::yield_now().await;
            }
            f.poll_cache().await
        } => claim.unwrap(),
    };
    let now = f.runtime.clock.now();
    f.runtime
        .signal_workflow(
            execution,
            SignalRequest {
                signal_name: "advance".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("advance".into()),
                    ..RequestContext::unattributed(now)
                },
                now,
            },
        )
        .await
        .unwrap();
    let Some(WorkflowActivation::WorkflowTask(next)) = f.poll_cache().await else {
        panic!("next task")
    };
    let mut completion = super::completion_inline_tests::completion(&next, false);
    run_by(&mut completion, "blue");
    completion.sticky = Some(StickySpec {
        legacy_deployment: false,
        queue: f.cache().task_queue,
        schedule_to_start_timeout: Duration::seconds(5),
    });
    f.runtime.complete_workflow_task(completion).await.unwrap();
    let renewed = f.state(run).await;
    assert_ne!(
        before.previous_started_event_id,
        renewed.previous_started_event_id
    );
    assert_eq!(before.sticky, renewed.sticky);
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    tokio::select! {
        answer = &mut query => panic!("early answer {answer:?}"),
        () = settle() => {}
    }
    assert_eq!(f.state(run).await.sticky, renewed.sticky);
    discovery_tests::stop(&f.runtime).await;
}

#[tokio::test(start_paused = true)]
async fn an_unchanged_or_unreadable_listing_preserves_the_query_offer() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let gated = GatedDeployments::open(store.clone());
    let f = Fixture::with_deployments(
        store.clone(),
        store,
        tokeira_clock::system_clock(),
        gated.clone(),
    );
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.set_current(Some("blue")).await;
    let key = f.start(f.request("steady")).await;
    let first = f.poll_now(Some("blue")).await.unwrap();
    let mut completion = super::completion_inline_tests::completion(&first, false);
    run_by(&mut completion, "blue");
    f.runtime.complete_workflow_task(completion).await.unwrap();
    let state = f.state(key).await;
    let runtime = f.runtime.clone();
    let query = tokio::spawn(async move {
        runtime
            .query_workflow(
                ExecutionRef {
                    namespace_id: state.namespace_id,
                    workflow_id: state.workflow_id,
                    run_id: Some(state.run_id),
                },
                "read".into(),
                Payloads::default(),
                Duration::seconds(15),
            )
            .await
    });
    settle().await;
    let broker = f.runtime.broker();
    let id = broker.first_query_id(&f.of(Some("blue"))).await.unwrap();
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    settle().await;
    assert_eq!(broker.first_query_id(&f.of(Some("blue"))).await, Some(id));
    gated.fail_listing.store(true, Ordering::SeqCst);
    f.registry.invalidate_routing(f.queue.namespace_id);
    settle().await;
    assert!(!query.is_finished());
    assert_eq!(broker.first_query_id(&f.of(Some("blue"))).await, Some(id));
    assert!(
        broker
            .poll_query_task(
                &f.of(Some("blue")),
                &WorkerIdentity("blue".into()),
                std::time::Duration::ZERO
            )
            .await
            .is_none()
    );
    gated.fail_listing.store(false, Ordering::SeqCst);
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    settle().await;
    assert_eq!(broker.first_query_id(&f.of(Some("blue"))).await, Some(id));
    let task = broker
        .poll_query_task(
            &f.of(Some("blue")),
            &WorkerIdentity("blue".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
    task.response_tx
        .send(QueryResult::Completed {
            result: Payloads::default(),
        })
        .unwrap();
    assert!(matches!(
        query.await.unwrap().unwrap(),
        QueryResult::Completed { .. }
    ));
    discovery_tests::stop(&f.runtime).await;
}
