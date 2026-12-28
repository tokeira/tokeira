//! An activity that its run can't start yet is offered again when it can, and
//! not before: a refused offer must not keep a poll and the store busy. An
//! activity that waits follows its queue's routing, however fast that changes.
//!
//! Every case drives a whole runtime over one store. Time is paused, so the
//! reads and offers that a case counts happened at the instants it names.

use super::{
    completion_inline_tests::completion,
    discovery_tests, ramp,
    repair_tests::{Point, Repo},
    start_routing_tests::{Fixture, run_by, settle},
    *,
};
use crate::{discovery::DISCOVERY_PERIOD, test_clock::TestClock};
use tokeira_kernel::{
    VersioningBehavior, WorkflowTaskFailedCause, WorkflowTaskTimedOutRequest,
    WorkflowTaskTimeoutType,
};
use tokeira_storage::{DeploymentTaskQueueType, InMemoryStore, read_probe::ReadProbe};
use tokio::task::JoinHandle;

const HELD: std::time::Duration = std::time::Duration::from_secs(10);
const PARKED: std::time::Duration = std::time::Duration::from_secs(60);

pub(super) type Poll = JoinHandle<Option<StartedActivityTask>>;

impl<R: RunRepository + 'static> Fixture<R> {
    /// Where `build`'s activities wait.
    pub(super) fn activities_of(&self, build: Option<&str>) -> QueueKey {
        QueueKey {
            task_kind: TaskKind::Activity,
            ..self.of(build)
        }
    }

    /// How many activities wait for `build` now.
    pub(super) async fn waiting(&self, build: Option<&str>) -> usize {
        let queue = self.activities_of(build);
        let stats = self.runtime.activity_broker.backlog_stats(&queue).await;
        stats.count
    }
}

async fn fixture() -> Fixture {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let f = Fixture::over(store.clone(), store, tokeira_clock::system_clock());
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.serve(DeploymentTaskQueueType::Activity).await;
    f
}

/// `build`'s activity poll, waiting for as long as a worker's would.
pub(super) fn park_activity(f: &Fixture, build: Option<&str>) -> Poll {
    let runtime = f.runtime.clone();
    let queue = f.activities_of(build);
    tokio::spawn(async move {
        runtime
            .poll_activity_task(queue, WorkerIdentity("worker".into()), PARKED)
            .await
            .unwrap()
    })
}

pub(super) fn schedule_activity<R>(f: &Fixture<R>) -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: "activity".into(),
        activity_type: "work".into(),
        task_queue: f.queue.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: None,
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(Duration::minutes(5)),
        heartbeat_timeout: None,
        priority: None,
    }
}

/// How often the run's owner was asked to start the activity.
fn starts(probe: &ReadProbe) -> usize {
    let reads = probe.report().counts;
    reads
        .get(&("execution-owner/activity-start", "logical"))
        .copied()
        .unwrap_or_default()
}

fn reads(probe: &ReadProbe) -> usize {
    probe.report().counts.values().sum()
}

/// Let `wait` pass a second at a time, giving everything that is ready a turn.
pub(super) async fn pass(wait: std::time::Duration) {
    settle().await;
    for _ in 0..wait.as_secs() {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        settle().await;
    }
}

/// A run on blue whose activity has reached green, which is current by now. The
/// activity can't start there until green has completed a workflow task, so the
/// first offer opened the run's move and was refused.
async fn moving(f: &Fixture) -> (RunKey, Poll, ReadProbe) {
    f.set_current(Some("blue")).await;
    let run_key = f.start(f.request("moving")).await;
    let task = f.poll_now(Some("blue")).await.expect("blue's task");
    f.set_current(Some("green")).await;
    let mut completed = completion(&task, false);
    run_by(&mut completed, "blue");
    completed.commands.push(schedule_activity(f));
    f.runtime.complete_workflow_task(completed).await.unwrap();
    let probe = ReadProbe::start(run_key, "moving");
    let poll = park_activity(f, Some("green"));
    settle().await;
    let info = f.state(run_key).await.versioning_info.unwrap();
    let target = info.version_transition.expect("the run is moving");
    assert_eq!(target.deployment().unwrap().build_id, "green");
    (run_key, poll, probe)
}

async fn workflow_task(f: &Fixture, build: &str) -> StartedWorkflowTask {
    f.poll_now(Some(build)).await.expect("the run's next task")
}

async fn complete(f: &Fixture, task: &StartedWorkflowTask, build: &str) {
    let mut completed = completion(task, false);
    run_by(&mut completed, build);
    f.runtime.complete_workflow_task(completed).await.unwrap();
}

/// The activity that `poll` receives, by the version it started on.
pub(super) async fn started_on(f: &Fixture, run_key: RunKey, poll: Poll) -> String {
    let task = poll.await.unwrap().expect("the waiting poll's activity");
    assert_eq!(task.run_key, run_key);
    let state = f.state(run_key).await;
    let versions = &state.activities["activity"].worker_versioning;
    let on = versions.last_deployment.as_ref();
    on.expect("a versioned worker started it").build_id.clone()
}

#[tokio::test(start_paused = true)]
async fn an_activity_is_offered_once_while_its_run_moves_to_a_new_version() {
    let f = fixture().await;
    let (run_key, poll, probe) = moving(&f).await;
    let offered = reads(&probe);
    pass(HELD).await;
    assert_eq!(starts(&probe), 1, "of {} run reads", reads(&probe));
    // Discovery still looks at the activity on each of its passes, so that a
    // lost release is found.
    let looks = usize::try_from(HELD.as_secs() / DISCOVERY_PERIOD.as_secs()).unwrap() + 1;
    assert!(reads(&probe) - offered <= looks);

    let task = workflow_task(&f, "green").await;
    let released = tokio::time::Instant::now();
    complete(&f, &task, "green").await;
    assert_eq!(started_on(&f, run_key, poll).await, "green");
    assert!(released.elapsed().is_zero(), "the completion offers it");
    assert_eq!(starts(&probe), 2);
    discovery_tests::stop(&f.runtime).await;
}

// A workflow task that fails or times out leaves the run moving: only a
// completion on the new version ends the move
// (service/history/workflow/workflow_task_state_machine.go:1341-1355 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_failed_or_timed_out_workflow_task_leaves_the_activity_held() {
    for times_out in [false, true] {
        let f = fixture().await;
        let (run_key, poll, probe) = moving(&f).await;
        let task = workflow_task(&f, "green").await;
        let now = f.runtime.clock.now();
        if times_out {
            let timed_out = Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: task.token.logical_seq,
                started_event_id: task.token.started_event_id,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now,
            });
            f.runtime.submit(run_key, timed_out).await.unwrap();
        } else {
            f.runtime
                .fail_workflow_task(
                    task.token,
                    WorkflowTaskFailedCause::NonDeterminismError,
                    None,
                    WorkerIdentity("worker".into()),
                    RequestContext::unattributed(now),
                    now,
                )
                .await
                .unwrap();
        }
        pass(HELD).await;
        assert_eq!(starts(&probe), 1, "times out: {times_out}");

        let retry = workflow_task(&f, "green").await;
        complete(&f, &retry, "green").await;
        assert_eq!(started_on(&f, run_key, poll).await, "green");
        assert_eq!(starts(&probe), 2, "times out: {times_out}");
        discovery_tests::stop(&f.runtime).await;
    }
}

// Changing the target of an open move offers nothing: the activity waits for the
// completion that ends the last one
// (service/history/workflow/mutable_state_impl.go:9735-9800 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_activity_waits_for_the_last_of_several_moves() {
    let f = fixture().await;
    let (run_key, green, probe) = moving(&f).await;
    let blue = park_activity(&f, Some("blue"));
    for build in ["blue", "green"] {
        f.set_current(Some(build)).await;
        f.runtime
            .reroute_waiting_workflow_tasks(&f.queue)
            .await
            .unwrap();
        settle().await;
        let task = workflow_task(&f, build).await;
        let info = f.state(run_key).await.versioning_info.unwrap();
        let target = info.version_transition;
        if build == "blue" {
            // Back on the version that the run never left.
            assert_eq!(target.unwrap().deployment().unwrap().build_id, "blue");
            let now = f.runtime.clock.now();
            f.runtime
                .fail_workflow_task(
                    task.token,
                    WorkflowTaskFailedCause::NonDeterminismError,
                    None,
                    WorkerIdentity("worker".into()),
                    RequestContext::unattributed(now),
                    now,
                )
                .await
                .unwrap();
            pass(HELD).await;
            assert_eq!(starts(&probe), 1);
        } else {
            assert_eq!(target.unwrap().deployment().unwrap().build_id, "green");
            pass(DISCOVERY_PERIOD).await;
            assert_eq!(starts(&probe), 1);
            complete(&f, &task, build).await;
        }
    }
    assert_eq!(started_on(&f, run_key, green).await, "green");
    assert_eq!(starts(&probe), 2);
    assert!(!blue.is_finished(), "blue's poll received nothing");
    blue.abort();
    discovery_tests::stop(&f.runtime).await;
}

#[tokio::test(start_paused = true)]
async fn an_activity_of_a_closed_run_is_not_offered_again() {
    let f = fixture().await;
    let (run_key, poll, probe) = moving(&f).await;
    let state = f.state(run_key).await;
    let now = f.runtime.clock.now();
    f.runtime
        .terminate_workflow(
            ExecutionRef {
                namespace_id: state.namespace_id,
                workflow_id: state.workflow_id,
                run_id: Some(state.run_id),
            },
            TerminateRequest {
                reason: "closed while moving".into(),
                details: None,
                identity: "operator".into(),
                links: Vec::new(),
                first_execution_run_id: None,
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await
        .unwrap();
    pass(HELD).await;
    assert_eq!(starts(&probe), 1);
    assert!(!poll.is_finished(), "the poll waits for other work");
    poll.abort();
    discovery_tests::stop(&f.runtime).await;
}

// The stored run is all that a new owner has. It must not offer the activity
// before the move ends, nor need a publication to offer it afterwards.
#[tokio::test(start_paused = true)]
async fn a_new_owner_holds_the_activity_and_finds_it_after_a_lost_publication() {
    let f = fixture().await;
    let (run_key, old, probe) = moving(&f).await;
    old.abort();
    discovery_tests::stop(&f.runtime).await;
    let f = Fixture::over(
        f.store.clone(),
        f.store.clone(),
        tokeira_clock::system_clock(),
    );

    let poll = park_activity(&f, Some("green"));
    pass(HELD).await;
    assert_eq!(starts(&probe), 1, "only the old owner was asked");

    let task = workflow_task(&f, "green").await;
    let lost = &f.runtime.outbound_publisher.publication_failure;
    *lost.lock().unwrap() = Some(TaskKind::Activity);
    let released = tokio::time::Instant::now();
    complete(&f, &task, "green").await;
    assert_eq!(*lost.lock().unwrap(), None, "the publication was lost");
    assert_eq!(started_on(&f, run_key, poll).await, "green");
    assert!(released.elapsed() <= DISCOVERY_PERIOD.saturating_mul(2));
    discovery_tests::stop(&f.runtime).await;
}

/// An unversioned run with one activity, scheduled `after` the clock's present.
async fn scheduled(f: &Fixture, after: Duration) -> RunKey {
    let run_key = f.start(f.request("unversioned")).await;
    let task = f.poll_now(None).await.expect("the run's first task");
    let mut completed = completion(&task, false);
    completed.now = f.runtime.clock.now() + after;
    completed.commands.push(schedule_activity(f));
    f.runtime.complete_workflow_task(completed).await.unwrap();
    run_key
}

#[tokio::test(start_paused = true)]
async fn an_activity_that_a_rule_pauses_is_offered_once() {
    let f = fixture().await;
    let run_key = scheduled(&f, Duration::ZERO).await;
    f.store
        .create_workflow_rule(
            f.queue.namespace_id,
            tokeira_types::WorkflowRuleRecord {
                id: "pause".into(),
                create_time: f.runtime.clock.now(),
                created_by_identity: "operator".into(),
                description: String::new(),
                trigger: tokeira_types::WorkflowRuleTrigger::ActivityStart {
                    predicate: "ActivityType = 'work'".into(),
                },
                visibility_query: String::new(),
                actions: vec![tokeira_types::WorkflowRuleAction::ActivityPause],
                expiration_time: None,
            },
            10,
        )
        .await
        .unwrap();
    let probe = ReadProbe::start(run_key, "rule");
    let poll = park_activity(&f, None);
    pass(HELD).await;
    assert_eq!(starts(&probe), 1);
    let state = f.state(run_key).await;
    assert!(state.activities["activity"].pause_info.is_some());
    poll.abort();
    discovery_tests::stop(&f.runtime).await;
}

// A dispatch row keeps microseconds, so discovery can offer an activity a moment
// before its owner's clock allows the start. Two nodes' clocks can differ by
// more. Neither may turn the wait into a loop.
#[tokio::test(start_paused = true)]
async fn an_activity_offered_before_it_is_due_is_not_offered_again_at_once() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let f = Fixture::over(store.clone(), store, Arc::new(TestClock::new()));
    let run_key = scheduled(&f, Duration::nanoseconds(500)).await;
    let probe = ReadProbe::start(run_key, "early");
    let poll = park_activity(&f, None);
    settle().await;
    assert_eq!(starts(&probe), 1);

    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    let task = poll.await.unwrap().expect("the activity is due");
    assert_eq!(task.run_key, run_key);
    discovery_tests::stop(&f.runtime).await;
}

// The ramp widens while the first change is still being applied. Every activity
// that still waits follows the wider ramp at once, and the overtaken work ends
// instead of reading the rest of the runs a second time.
#[tokio::test(start_paused = true)]
async fn a_routing_change_overtakes_the_one_before_it_for_activities() {
    const RUNS: usize = 40;
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let repo = Arc::new(Repo::with_inner((*store).clone()));
    let f = Fixture::over(store, repo.clone(), tokeira_clock::system_clock());
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.serve(DeploymentTaskQueueType::Activity).await;
    f.set_current(None).await;
    for index in 0..RUNS {
        f.start(f.request(&format!("ramp-{index}"))).await;
        let task = f.poll_now(None).await.expect("the run's first task");
        let mut completed = completion(&task, false);
        completed.commands.push(schedule_activity(&f));
        f.runtime.complete_workflow_task(completed).await.unwrap();
    }
    assert_eq!(f.waiting(None).await, RUNS);

    let queue = f.activities_of(None);
    f.set_current(Some("blue")).await;
    f.set_ramp("green", 25.0).await;
    *repo.observed_loads.lock().unwrap() = Some(Vec::new());
    let reads = || repo.observed_loads.lock().unwrap().as_ref().unwrap().len();
    let (first_reads, resume_first) = repo.pause(Point::Load);
    f.runtime.reroute_waiting_activities(&queue).await.unwrap();
    first_reads.await.unwrap();

    f.set_ramp("green", 50.0).await;
    let (second_reads, resume_second) = repo.pause(Point::Load);
    f.runtime.reroute_waiting_activities(&queue).await.unwrap();
    second_reads.await.unwrap();
    resume_first.send(()).unwrap();
    settle().await;
    assert_eq!(reads(), 2, "the overtaken change reads no further run");

    resume_second.send(()).unwrap();
    settle().await;
    // A poll of either version asks again. The routing is the same, so no run is
    // read for it.
    f.runtime.reroute_waiting_activities(&queue).await.unwrap();
    settle().await;
    assert_eq!(reads(), RUNS + 1);
    let ramped = (0..RUNS)
        .filter(|index| ramp::threshold(&format!("ramp-{index}")) <= 50.0)
        .count();
    assert_eq!(f.waiting(Some("green")).await, ramped);
    assert_eq!(f.waiting(Some("blue")).await, RUNS - ramped);
    discovery_tests::stop(&f.runtime).await;
}

// A pinned run keeps its activity on the pin while the pin's workers serve the
// activity's queue. If they don't, the activity is independent and follows its
// queue's own routing
// (service/matching/task_queue_partition_manager.go:2156-2209 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_routing_change_moves_only_the_independent_activities_of_pinned_runs() {
    for dependent in [true, false] {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let f = Fixture::over(store.clone(), store, tokeira_clock::system_clock());
        f.serve(DeploymentTaskQueueType::Workflow).await;
        f.register("green", DeploymentTaskQueueType::Activity).await;
        if dependent {
            f.register("blue", DeploymentTaskQueueType::Activity).await;
        }
        f.set_current(Some("blue")).await;
        let run_key = f.start(f.request("pinned")).await;
        let task = f.poll_now(Some("blue")).await.expect("blue's task");
        let mut completed = completion(&task, false);
        run_by(&mut completed, "blue");
        completed.versioning_behavior = VersioningBehavior::Pinned;
        completed.commands.push(schedule_activity(&f));
        f.runtime.complete_workflow_task(completed).await.unwrap();
        let before = dependent.then_some("blue");
        assert_eq!(f.waiting(before).await, 1, "dependent: {dependent}");

        f.set_current(Some("green")).await;
        let changed = tokio::time::Instant::now();
        let queue = f.activities_of(None);
        f.runtime.reroute_waiting_activities(&queue).await.unwrap();
        settle().await;
        let after = if dependent { "blue" } else { "green" };
        assert_eq!(f.waiting(Some(after)).await, 1, "dependent: {dependent}");
        let poll = park_activity(&f, Some(after));
        assert_eq!(started_on(&f, run_key, poll).await, after);
        assert!(changed.elapsed().is_zero());
        discovery_tests::stop(&f.runtime).await;
    }
}
