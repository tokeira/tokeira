//! Tasks that wait on one node follow a routing change that another node stored.
//!
//! Every case runs nodes over one store, each with a registry and so with a routing
//! listing of its own. Time is paused. What a case sees at the instant of the change
//! needed no timer, no later poll and no pass of discovery.

use super::*;
use crate::{
    ActivityOfferOutcome, ActivityQueueOffer, WorkflowOffer, WorkflowOfferMoved,
    WorkflowOfferOutcome, WorkflowTaskStarter,
    runtime::{
        activity_redirect_tests::{park_activity, pass, schedule_activity, started_on},
        completion_inline_tests::completion,
        discovery_tests,
        start_routing_tests::{Fixture, Poll, build_of, delivered, run_by, settle},
        workflow_task::{prepared_tests::GatedDeployments, route_activity_task_queue},
    },
};
use std::sync::atomic::Ordering;
use tokeira_kernel::VersioningBehavior;
use tokeira_storage::{DeploymentTaskQueueType, InMemoryStore};
use tokeira_types::{bundle_for_partition, execution_home_bundle, workflow_queue_partition};
use tokio::time::Instant;

const ACTIVITY: DeploymentTaskQueueType = DeploymentTaskQueueType::Activity;

/// Two nodes that serve the same runs. The first is home to the queue's polls, and
/// the second makes the changes. Blue's and green's workers poll workflow tasks.
async fn nodes() -> [Fixture; 2] {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let node = || {
        let clock = tokeira_clock::system_clock();
        Fixture::over(store.clone(), store.clone(), clock)
    };
    let nodes = [node(), node()];
    nodes[0].serve(DeploymentTaskQueueType::Workflow).await;
    nodes
}

async fn stop(nodes: [Fixture; 2]) {
    for node in nodes {
        discovery_tests::stop(&node.runtime).await;
    }
}

fn worker() -> WorkerIdentity {
    WorkerIdentity("worker".into())
}

/// What `node` does with the other one's notice.
async fn follow(node: &Fixture) {
    let namespace_id = node.queue.namespace_id;
    node.runtime.follow_new_routing(namespace_id).await.unwrap();
}

/// The run's waiting workflow task, as its owner offers it to `build`'s queue.
async fn offer(owner: &Fixture, run_key: RunKey, build: Option<&str>) -> WorkflowOffer {
    let state = owner.state(run_key).await;
    let home = owner.runtime.execution_home(&state);
    let mut offer = WorkflowOffer::from_state(&state, home)
        .unwrap()
        .expect("the run's task waits");
    offer.hint.task.queue = owner.of(build);
    offer
}

async fn receive(home: &Fixture, offer: &WorkflowOffer) {
    let destination = home.runtime.workflow_delivery.destination(&home.queue);
    let received = home
        .runtime
        .admit_pushed_workflow_offer(offer, destination)
        .await;
    assert_eq!(received, Ok(WorkflowOfferOutcome::Admitted));
}

/// Start a run on blue, pinned, whose activity's queue blue doesn't serve. The
/// activity follows its queue's own routing.
async fn independent_activity(node: &Fixture, workflow: &str) -> RunKey {
    node.set_current(Some("blue")).await;
    let run_key = node.start(node.request(workflow)).await;
    let task = node.poll_now(Some("blue")).await.expect("blue's task");
    let mut completed = completion(&task, false);
    run_by(&mut completed, "blue");
    completed.versioning_behavior = VersioningBehavior::Pinned;
    completed.commands.push(schedule_activity(node));
    node.runtime
        .complete_workflow_task(completed)
        .await
        .unwrap();
    run_key
}

/// `poll` receives the run's task without any time passing.
async fn at_once(poll: Poll, run_key: RunKey, build: Option<&str>) {
    let from = Instant::now();
    let task = delivered(poll).await;
    assert_eq!(task.run_key, run_key);
    assert_eq!(build_of(&task), build);
    assert!(from.elapsed().is_zero(), "after {:?}", from.elapsed());
}

#[tokio::test(start_paused = true)]
async fn a_waiting_poll_receives_the_tasks_of_another_nodes_change_at_once() {
    for (before, after) in [
        (None, Some("blue")),
        (Some("blue"), None),
        (Some("blue"), Some("green")),
    ] {
        let [home, other] = nodes().await;
        home.set_current(before).await;
        let run_key = home.start(home.request("waiting")).await;
        let poll = home.park(after).await;
        other.set_current(after).await;
        settle().await;
        assert!(!poll.is_finished(), "this node doesn't know of the change");

        follow(&home).await;
        // A repeated notice does no harm.
        follow(&home).await;
        at_once(poll, run_key, after).await;
        stop([home, other]).await;
    }
}

// The offer of an activity that nobody can take ends after some seconds. Only its
// dispatch row is left then, and the change has to make discovery look for it.
#[tokio::test(start_paused = true)]
async fn a_waiting_poll_receives_the_activities_of_another_nodes_change_at_once() {
    for expired in [false, true] {
        let [home, other] = nodes().await;
        home.register("green", ACTIVITY).await;
        let run_key = independent_activity(&home, "pinned").await;
        let poll = park_activity(&home, Some("green"));
        if expired {
            pass(std::time::Duration::from_secs(6)).await;
        }
        assert_eq!(home.waiting(None).await, usize::from(!expired));
        other.set_current(Some("green")).await;
        settle().await;
        assert!(!poll.is_finished(), "this node doesn't know of the change");

        let changed = Instant::now();
        follow(&home).await;
        assert_eq!(started_on(&home, run_key, poll).await, "green");
        assert!(changed.elapsed().is_zero(), "expired: {expired}");
        stop([home, other]).await;
    }
}

// The node that offers a task may still hold the old routing for a second, and has
// another second to deliver the offer.
#[tokio::test(start_paused = true)]
async fn a_task_routed_before_the_change_follows_it_when_it_arrives() {
    let [home, other] = nodes().await;
    home.set_current(Some("blue")).await;
    // Every poll of a versioned worker asks for this.
    let polled = home.runtime.reroute_waiting_workflow_tasks(&home.queue);
    polled.await.unwrap();
    other.set_current(Some("green")).await;
    follow(&home).await;

    let late = other.start(other.request("late")).await;
    receive(&home, &offer(&other, late, Some("blue")).await).await;
    settle().await;
    let broker = home.runtime.broker();
    let green = home.of(Some("green"));
    let waits = broker.try_claim_workflow_task(&green, late).await;
    assert!(waits.is_some(), "the late task waits for green");

    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    // By now every node goes by the new routing, so nothing is read for an offer.
    let later = other.start(other.request("later")).await;
    receive(&home, &offer(&other, later, Some("blue")).await).await;
    settle().await;
    let blue = home.of(Some("blue"));
    let waits = broker.try_claim_workflow_task(&blue, later).await;
    assert!(waits.is_some(), "the offer is taken as it came");
    stop([home, other]).await;
}

#[tokio::test(start_paused = true)]
async fn an_activity_routed_before_the_change_follows_it_when_it_arrives() {
    let [home, other] = nodes().await;
    home.register("green", ACTIVITY).await;
    let run_key = independent_activity(&other, "late").await;
    let activities = home.activities_of(None);
    let reroute = || home.runtime.reroute_waiting_activities(&activities);
    reroute().await.unwrap();
    other.set_current(Some("green")).await;
    follow(&home).await;

    let state = other.state(run_key).await;
    let offer = ActivityQueueOffer::from_state(
        &state,
        &state.activities["activity"],
        other.runtime.execution_home(&state),
        other.runtime.clock.now(),
    )
    .map(|mut offer| {
        offer.task.queue = activities.clone();
        offer
    })
    .expect("the activity waits");
    let destination = home.runtime.activity_delivery.destination(&activities);
    let received = home
        .runtime
        .receive_activity_offer(offer, destination)
        .await;
    assert_eq!(received, ActivityOfferOutcome::Admitted);
    settle().await;
    assert_eq!(home.waiting(Some("green")).await, 1);
    assert_eq!(home.waiting(None).await, 0);
    stop([home, other]).await;
}

// A node that only owns runs has no waiting task to move. It still offers tasks to
// the homes of their queues, which take them as they come.
#[tokio::test(start_paused = true)]
async fn a_node_without_a_queue_routes_by_another_nodes_change_once_it_is_told() {
    let [home, other] = nodes().await;
    home.register("green", ACTIVITY).await;
    let run_key = independent_activity(&home, "pinned").await;
    let deployments = GatedDeployments::open(home.store.clone());
    let owner = Fixture::with_deployments(
        home.store.clone(),
        home.store.clone(),
        tokeira_clock::system_clock(),
        deployments.clone(),
    );
    let state = owner.state(run_key).await;
    let registry = owner.runtime.deployment_registry();
    let route = async || {
        let activity = &state.activities["activity"];
        let queue = activity_dispatch_task(run_key, &state, activity).queue;
        let routed = route_activity_task_queue(registry.as_ref(), &state, queue, 0).await;
        routed.unwrap().0.build_id
    };
    assert_eq!(route().await, None);

    other.set_current(Some("green")).await;
    follow(&owner).await;
    let queues = owner.runtime.broker();
    let queues = queues.routed_task_queues(owner.queue.namespace_id).await;
    assert!(queues.is_empty(), "{queues:?}");
    // What it routes next can't wait for another read.
    deployments.closed.store(true, Ordering::SeqCst);
    assert_eq!(route().await, Some(BuildId("green".into())));
    discovery_tests::stop(&owner.runtime).await;
    stop([home, other]).await;
}

// The queue's home can hear of a change before the run's owner does. The owner
// can't tell from what it holds which of them is behind.
#[tokio::test(start_paused = true)]
async fn an_owner_reads_the_routing_again_before_it_refuses_a_start() {
    let [owner, other] = nodes().await;
    owner.set_current(Some("blue")).await;
    let run_key = owner.start(owner.request("forwarded")).await;
    other.set_current(Some("green")).await;

    let on = async |build| offer(&owner, run_key, Some(build)).await.hint.task;
    let start = |task| owner.runtime.start_forwarded_workflow_task(task, worker());
    let started = start(on("green").await).await.unwrap();
    assert_eq!(build_of(&started), Some("green"));

    let run_key = owner.start(owner.request("behind")).await;
    let on = async |build| offer(&owner, run_key, Some(build)).await.hint.task;
    let refused = start(on("blue").await).await.unwrap_err();
    assert!(refused.is::<WorkflowOfferMoved>(), "{refused:?}");
    let pending = owner.state(run_key).await.pending_workflow_task.unwrap();
    assert_eq!(pending.started_event_id, None);
    stop([owner, other]).await;
}

// The worker that caches a run keeps its tasks when unversioned workers become
// current (service/matching/task_queue_partition_manager.go:2168-2172,2214-2224 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_owner_starts_a_cached_runs_task_after_a_change_to_unversioned_workers() {
    let [owner, other] = nodes().await;
    let run_key = owner.cache_on_blue(true).await.run_key;
    owner.set_current(None).await;
    let mut task = offer(&owner, run_key, None).await.hint.task;
    task.queue = owner.cache();
    task.normal_queue = Some(owner.queue.clone());
    let started = owner
        .runtime
        .start_forwarded_workflow_task(task, worker())
        .await
        .unwrap();
    assert_eq!(started.run_key, run_key);
    assert_eq!(build_of(&started), Some("blue"));
    stop([owner, other]).await;
}

/// Reaches the owner of the runs that the queue's home doesn't run.
#[derive(Debug)]
struct Owner(Arc<TokeiraRuntime<InMemoryStore>>);

#[async_trait::async_trait]
impl WorkflowTaskStarter for Owner {
    async fn start(
        &self,
        _: ShardId,
        offered: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        self.0.start_forwarded_workflow_task(offered, worker).await
    }
}

// The run's owner can hear of a change before the queue's home does. Its refusal
// must not leave the task to the next pass of discovery.
#[tokio::test(start_paused = true)]
async fn a_task_that_its_owner_says_has_moved_is_offered_to_the_new_version_at_once() {
    let [home, owner] = nodes().await;
    home.set_current(Some("blue")).await;
    owner.set_current(Some("green")).await;
    // The first node keeps the queue's shard, so the run needs another one.
    let namespace_id = home.queue.namespace_id;
    let partition = workflow_queue_partition(namespace_id, &home.queue.task_queue.0, 8);
    let queue_home = bundle_for_partition(partition, 8);
    let (request, execution_home) = (0..100)
        .map(|n| owner.request(&format!("moved-{n}")))
        .map(|request| {
            let workflow = request.workflow_id.0.as_bytes();
            let home = execution_home_bundle(namespace_id.0.as_bytes(), workflow, 8);
            (request, home)
        })
        .find(|(_, execution_home)| *execution_home != queue_home)
        .unwrap();
    home.runtime
        .shard_owner
        .write()
        .unwrap()
        .remove(execution_home);
    home.runtime
        .set_workflow_task_starter(Arc::new(Owner(owner.runtime.clone())));
    let (blue, green) = (
        home.park(Some("blue")).await,
        home.park(Some("green")).await,
    );

    let run_key = owner.start(request).await;
    receive(&home, &offer(&owner, run_key, Some("blue")).await).await;
    at_once(green, run_key, Some("green")).await;
    assert!(!blue.is_finished(), "blue's poll waits on");
    blue.abort();
    stop([home, owner]).await;
}

// While an upgrade goes on, a node of 0.9.1 can store the change, and such a node
// tells nobody. The offers of the waiting tasks end on their own, and discovery
// then offers the tasks by the new routing.
#[tokio::test(start_paused = true)]
async fn waiting_tasks_follow_a_change_that_no_node_tells_of_within_seconds() {
    let [home, other] = nodes().await;
    home.register("green", ACTIVITY).await;
    let activity_run = independent_activity(&home, "pinned").await;
    let activity = park_activity(&home, Some("green"));
    let task_run = home.start(home.request("waiting")).await;
    let task = home.park(Some("green")).await;
    settle().await;
    other.set_current(Some("green")).await;
    let changed = Instant::now();
    settle().await;
    assert!(!task.is_finished() && !activity.is_finished());

    let task = delivered(task).await;
    assert_eq!((task.run_key, build_of(&task)), (task_run, Some("green")));
    let on = started_on(&home, activity_run, activity).await;
    assert_eq!(on, "green");
    let bound = crate::workflow_offers::READY_RETENTION + crate::discovery::DISCOVERY_PERIOD * 2;
    assert!(changed.elapsed() <= bound, "after {:?}", changed.elapsed());
    stop([home, other]).await;
}
