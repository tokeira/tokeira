//! Scaling decisions by the polled version's part of the queue, on workflow
//! and activity queues alike.

use super::*;
use crate::ReadyBacklog;
use tokeira_types::{BuildId, DeploymentId, TaskKind};

const PAST_THE_RATE_WINDOW: Duration = Duration::from_secs(40);
const YOUNG: Duration = Duration::from_millis(10);

enum Fixture {
    Workflow(InMemoryBroker),
    Activity(InMemoryActivityBroker),
}

impl Fixture {
    fn both() -> [Self; 2] {
        [
            Self::Workflow(
                InMemoryBroker::default().with_clock(Arc::new(crate::test_clock::TestClock::new())),
            ),
            Self::Activity(InMemoryActivityBroker::default()),
        ]
    }

    /// The queue of build `build` of deployment `d`, or the default queue.
    fn queue(&self, build: Option<&str>) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName("orders".into()),
            task_kind: match self {
                Self::Workflow(_) => TaskKind::Workflow,
                Self::Activity(_) => TaskKind::Activity,
            },
            deployment: build.map(|_| DeploymentId("d".into())),
            build_id: build.map(|build| BuildId(build.into())),
        }
    }

    async fn publish(&self, queue: &QueueKey, source: TaskSource) -> RunKey {
        let run_key = RunKey::new();
        match self {
            Self::Workflow(broker) => {
                broker
                    .publish_workflow_task_at_home(
                        workflow_task(queue, run_key),
                        source,
                        None,
                        None,
                    )
                    .await;
            }
            Self::Activity(broker) => {
                let task = DispatchableActivityTask {
                    run_key,
                    queue: queue.clone(),
                    activity_id: "activity".into(),
                    schedule_event_id: 7,
                    attempt: 1,
                    stamp: 0,
                    dispatch_revision: i64::from(source == TaskSource::Default),
                    priority: None,
                    order: None,
                };
                broker.publish_activity_task(task, None).await.unwrap();
            }
        }
        run_key
    }

    /// Take one task and return what its match saw.
    async fn poll(&self, queue: &QueueKey) -> PollMatch {
        let worker = WorkerIdentity("worker".into());
        let (taken, matched) = match self {
            Self::Workflow(broker) => {
                let (polled, matched) = crate::scope_poll_match(
                    None,
                    broker.poll_workflow_task(queue, &worker, Duration::ZERO),
                )
                .await;
                (polled.unwrap().is_some(), matched)
            }
            Self::Activity(broker) => {
                let (polled, matched) =
                    crate::scope_poll_match(None, broker.poll_activity_task(queue, Duration::ZERO))
                        .await;
                (polled.unwrap().is_some(), matched)
            }
        };
        assert!(taken);
        matched.expect("the take records its match")
    }

    /// Move every task that waits on the default queue to `target`.
    async fn promote(&self, target: &QueueKey) {
        match self {
            Self::Workflow(broker) => {
                let routing = StoredRoutingConfig::default();
                let waiting = broker
                    .waiting_under_old_routing(target, 1, || routing)
                    .await;
                for task in waiting {
                    broker
                        .settle_waiting_task(&task, target.clone(), TaskSource::Default, 1)
                        .await;
                }
            }
            Self::Activity(broker) => {
                let waiting = broker.unversioned_ready_tasks(target).await;
                let routes = waiting
                    .into_iter()
                    .map(|task| {
                        (
                            (task.run_key, task.activity_id, task.attempt),
                            target.clone(),
                        )
                    })
                    .collect();
                broker
                    .reroute_unversioned_ready_tasks(target, &routes)
                    .await;
            }
        }
    }

    async fn decide_with(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        versions: impl FnOnce() -> Versions,
    ) -> Option<i32> {
        match self {
            Self::Workflow(broker) => {
                broker
                    .poller_scaling_decision(queue, matched, matched.at, 1, false, versions)
                    .await
            }
            Self::Activity(broker) => {
                broker
                    .poller_scaling_decision(queue, matched, matched.at, 1, versions)
                    .await
            }
        }
    }

    /// The decision with `current` and `ramping` as builds of deployment `d`.
    async fn decide(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        current: Option<&str>,
        ramping: Option<&str>,
        percentage: f32,
    ) -> Option<i32> {
        let id = |build: &str| format!("d:{build}");
        self.decide_with(queue, matched, || {
            Versions::splitting(
                current.map(id).as_deref(),
                ramping.map(id).as_deref(),
                percentage,
            )
        })
        .await
    }

    /// Take a new task of `queue`'s own, which leaves its rates in balance.
    async fn poll_young(&self, queue: &QueueKey) -> PollMatch {
        self.publish(queue, TaskSource::Own).await;
        tokio::time::advance(YOUNG).await;
        self.poll(queue).await
    }
}

fn workflow_task(queue: &QueueKey, run_key: RunKey) -> DispatchableWorkflowTask {
    DispatchableWorkflowTask {
        run_key,
        logical_seq: LogicalTaskSeq(1),
        queue: queue.clone(),
        sticky_preferred: None,
        normal_queue: None,
        sticky_deadline: None,
        priority: None,
        order: None,
    }
}

// service/matching/task_queue_partition_manager.go:1384-1477 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn aged_unpinned_work_counts_for_the_current_version_alone() {
    for fixture in Fixture::both() {
        let (default, blue) = (fixture.queue(None), fixture.queue(Some("blue")));
        for _ in 0..2 {
            fixture.publish(&default, TaskSource::Default).await;
        }
        tokio::time::advance(PAST_THE_RATE_WINDOW).await;
        let matched = fixture.poll_young(&blue).await;
        assert_eq!(matched.backlog.default.total().0, 2);
        assert_eq!(matched.backlog.own.total(), (1, YOUNG));
        assert_eq!(
            fixture
                .decide(&blue, &matched, Some("blue"), None, 0.0)
                .await,
            Some(1)
        );
        // An unversioned poll can still take work that came before the routing.
        let matched = fixture.poll(&default).await;
        assert_eq!(
            fixture
                .decide(&default, &matched, Some("blue"), None, 0.0)
                .await,
            None
        );
        assert_eq!(
            fixture.decide(&default, &matched, None, None, 0.0).await,
            Some(1)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_ramp_divides_the_aged_backlog() {
    for fixture in Fixture::both() {
        let [default, blue, green] = [None, Some("blue"), Some("green")].map(|b| fixture.queue(b));
        // Half of it already waits for the version it was routed to.
        for queue in [&default, &blue] {
            for _ in 0..5 {
                fixture.publish(queue, TaskSource::Default).await;
            }
        }
        tokio::time::advance(PAST_THE_RATE_WINDOW).await;
        let ramping = fixture.poll_young(&green).await;
        let unversioned = fixture.poll(&default).await;
        let current = fixture.poll(&blue).await;
        let split = async |queue, matched, ramp, percentage| {
            fixture
                .decide(queue, matched, Some("blue"), ramp, percentage)
                .await
        };
        for (queue, matched) in [(&blue, &current), (&green, &ramping)] {
            assert_eq!(split(queue, matched, Some("green"), 30.0).await, Some(1));
        }
        assert_eq!(
            split(&default, &unversioned, Some("green"), 30.0).await,
            None
        );
        // A ramp to unversioned leaves the default queue its share.
        assert_eq!(split(&default, &unversioned, None, 30.0).await, Some(1));
        assert_eq!(split(&blue, &current, None, 30.0).await, Some(1));
        // A ramp of zero gives the ramping version nothing.
        assert_eq!(split(&green, &ramping, Some("green"), 0.0).await, None);
        assert_eq!(split(&blue, &current, Some("green"), 0.0).await, Some(1));
    }
}

#[tokio::test(start_paused = true)]
async fn a_version_outside_routing_counts_only_its_pinned_work() {
    for (source, expected) in [(TaskSource::Default, None), (TaskSource::Own, Some(1))] {
        for fixture in Fixture::both() {
            let red = fixture.queue(Some("red"));
            fixture.publish(&red, source).await;
            tokio::time::advance(PAST_THE_RATE_WINDOW).await;
            let matched = fixture.poll(&red).await;
            assert_eq!(
                fixture
                    .decide(&red, &matched, Some("blue"), Some("green"), 30.0)
                    .await,
                expected
            );
        }
    }
}

// A move changes the queue a task waits on, not where it counts.
#[tokio::test(start_paused = true)]
async fn a_promoted_task_still_counts_on_the_default_queue() {
    for fixture in Fixture::both() {
        let blue = fixture.queue(Some("blue"));
        fixture
            .publish(&fixture.queue(None), TaskSource::Default)
            .await;
        tokio::time::advance(PAST_THE_RATE_WINDOW).await;
        fixture.promote(&blue).await;
        let matched = fixture.poll(&blue).await;
        assert_eq!(matched.backlog.default.total().0, 1);
        assert_eq!(matched.backlog.own, ReadyBacklog::default());
        // The current version moved on before this poll's decision.
        for (current, expected) in [("green", None), ("blue", Some(1))] {
            assert_eq!(
                fixture
                    .decide(&blue, &matched, Some(current), None, 0.0)
                    .await,
                expected
            );
        }
    }
}

// A run that was pinned when its task was offered, and isn't any more, takes its
// task's count along. No task is a version's own on the default queue.
#[tokio::test]
async fn a_moved_workflow_task_counts_where_its_run_does_now() {
    let [fixture, _] = Fixture::both();
    let Fixture::Workflow(broker) = &fixture else {
        unreachable!("the first fixture is the workflow broker");
    };
    let (blue, green) = (fixture.queue(Some("blue")), fixture.queue(Some("green")));
    let cases = [
        (green.clone(), TaskSource::Default, (1, 0)),
        (green, TaskSource::Own, (0, 1)),
        (fixture.queue(None), TaskSource::Own, (1, 0)),
    ];
    for (change, (to, source, expected)) in cases.into_iter().enumerate() {
        fixture.publish(&blue, TaskSource::Own).await;
        let sequence = change as u64 + 1;
        let routing = StoredRoutingConfig {
            revision_number: change as i64 + 1,
            ..StoredRoutingConfig::default()
        };
        let waiting = broker
            .waiting_under_old_routing(&blue, sequence, || routing)
            .await;
        for task in waiting {
            broker
                .settle_waiting_task(&task, to.clone(), source, sequence)
                .await;
        }
        let backlog = fixture.poll(&to).await.backlog;
        assert_eq!(
            (backlog.default.total().0, backlog.own.total().0),
            expected,
            "moved to {to:?} as {source:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_rerouted_activity_still_counts_on_the_default_queue() {
    let [_, fixture] = Fixture::both();
    let blue = fixture.queue(Some("blue"));
    let run_key = fixture
        .publish(&fixture.queue(None), TaskSource::Default)
        .await;
    tokio::time::advance(PAST_THE_RATE_WINDOW).await;
    let Fixture::Activity(broker) = &fixture else {
        unreachable!("the second fixture is the activity broker");
    };
    let routes = HashMap::from([((run_key, "activity".to_owned(), 1), blue.clone())]);
    broker.reroute_unversioned_ready_tasks(&blue, &routes).await;
    let matched = fixture.poll(&blue).await;
    assert_eq!(
        fixture
            .decide(&blue, &matched, Some("green"), None, 0.0)
            .await,
        None
    );
}

// Adds count on the queue that a task was routed to at the time
// (service/matching/physical_task_queue_manager.go:607-624 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn adds_from_before_a_promotion_count_for_the_current_version() {
    for fixture in Fixture::both() {
        let (default, blue) = (fixture.queue(None), fixture.queue(Some("blue")));
        for _ in 0..4 {
            fixture.publish(&default, TaskSource::Default).await;
        }
        tokio::time::advance(YOUNG).await;
        let unversioned = fixture.poll(&default).await;
        assert_eq!(
            fixture
                .decide(&default, &unversioned, None, None, 0.0)
                .await,
            Some(1)
        );
        fixture.promote(&blue).await;
        let current = fixture.poll(&blue).await;
        for (queue, matched, expected) in
            [(&default, &unversioned, None), (&blue, &current, Some(1))]
        {
            assert_eq!(
                fixture
                    .decide(queue, matched, Some("blue"), None, 0.0)
                    .await,
                expected
            );
        }
    }
}

// A legacy build has a queue of its own that matching treats as unversioned, so
// it loses as much as the default queue gives to versions
// (service/matching/task_queue_partition_manager.go:1434-1465 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_legacy_build_keeps_what_the_default_queue_does_not_give_away() {
    for (unpinned, expected) in [(0, Some(1)), (1, None)] {
        for fixture in Fixture::both() {
            let legacy = QueueKey {
                build_id: Some(BuildId("1.0".into())),
                ..fixture.queue(None)
            };
            fixture.publish(&legacy, TaskSource::Own).await;
            for _ in 0..unpinned {
                fixture
                    .publish(&fixture.queue(None), TaskSource::Default)
                    .await;
            }
            tokio::time::advance(PAST_THE_RATE_WINDOW).await;
            let matched = fixture.poll(&legacy).await;
            assert_eq!(matched.backlog.own.total().0, 1);
            assert_eq!(
                fixture.decide(&legacy, &matched, None, None, 0.0).await,
                Some(1)
            );
            assert_eq!(
                fixture
                    .decide(&legacy, &matched, Some("blue"), None, 0.0)
                    .await,
                expected
            );
        }
    }
}

// Finding the routing walks the namespace's deployments, so a poll that gets no
// decision, or a decrease, doesn't look for it.
#[tokio::test(start_paused = true)]
async fn routing_is_read_only_for_a_decision_that_needs_it() {
    for fixture in Fixture::both() {
        let queue = fixture.queue(None);
        let matched = fixture.poll_young(&queue).await;
        for _ in 0..10 {
            fixture.decide(&queue, &matched, None, None, 0.0).await;
        }
        let refused = fixture
            .decide_with(&queue, &matched, || panic!("the limiter refused"))
            .await;
        assert_eq!(refused, None);
        let waited = PollMatch {
            at: matched.at + poller_scaling::SCALING_WAIT_TIME,
            retried_at: Some(matched.at),
            ..matched
        };
        let decreased = fixture
            .decide_with(&queue, &waited, || panic!("the wait decided"))
            .await;
        assert_eq!(decreased, Some(-1));
    }
}

/// An aged sticky task and the match of the sticky poll that took it.
async fn aged_sticky_poll(broker: &InMemoryBroker, queue: &QueueKey) -> PollMatch {
    let worker = WorkerIdentity("sticky".into());
    assert!(broker.record_workflow_poller(queue, &worker).await);
    let mut task = workflow_task(queue, RunKey::new());
    task.sticky_preferred = Some(worker.clone());
    // Its run is pinned, but a sticky queue has only a default queue.
    broker
        .publish_workflow_task_at_home(task, TaskSource::Own, None, None)
        .await;
    tokio::time::advance(PAST_THE_RATE_WINDOW).await;
    let (polled, matched) = crate::scope_poll_match(
        None,
        broker.poll_workflow_activation_with_kind(queue, None, true, &worker, Duration::ZERO),
    )
    .await;
    assert!(matches!(
        polled.unwrap(),
        Some(WorkflowPollResult::Queued(..))
    ));
    matched.expect("the take records its match")
}

// service/matching/user_data_manager.go:277-290 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_sticky_queue_keeps_only_what_its_routing_leaves() {
    let [fixture, _] = Fixture::both();
    let Fixture::Workflow(broker) = &fixture else {
        unreachable!("the first fixture is the workflow broker");
    };
    let queue = fixture.queue(Some("blue"));
    let matched = aged_sticky_poll(broker, &queue).await;
    assert_eq!(matched.backlog.default.total().0, 1);
    for (current, expected) in [(None, Some(1)), (Some("d:blue"), None)] {
        let decision = broker
            .poller_scaling_decision(&queue, &matched, matched.at, 1, true, || {
                Versions::splitting(current, None, 0.0)
            })
            .await;
        assert_eq!(decision, expected);
    }
}

/// Park a poll and return it with its waiter registered.
async fn park(
    broker: &InMemoryBroker,
    queue: &QueueKey,
    sticky: bool,
    worker: &str,
) -> tokio::task::JoinHandle<Result<Option<WorkflowPollResult>>> {
    let parked = broker.workflow_waiter_counts().await;
    let poll = tokio::spawn({
        let (broker, queue) = (broker.clone(), queue.clone());
        let worker = WorkerIdentity(worker.into());
        async move {
            broker
                .poll_workflow_activation_with_kind(
                    &queue,
                    None,
                    sticky,
                    &worker,
                    Duration::from_secs(60),
                )
                .await
        }
    });
    while broker.workflow_waiter_counts().await == parked {
        tokio::task::yield_now().await;
    }
    poll
}

// A sticky partition takes only its own worker's work
// (service/matching/task_queue_partition_manager.go:739-760 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_start_passes_over_sticky_polls_of_the_same_name() {
    let [fixture, _] = Fixture::both();
    let Fixture::Workflow(broker) = &fixture else {
        unreachable!("the first fixture is the workflow broker");
    };
    let queue = fixture.queue(None);
    let gone = park(broker, &queue, true, "gone").await;
    let sticky = park(broker, &queue, true, "sticky").await;
    let normal = park(broker, &queue, false, "normal").await;
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());

    let reserved = broker.try_reserve_poller(&queue).await.unwrap();
    assert_eq!(reserved.worker_identity().0, "normal");
    assert!(broker.try_reserve_poller(&queue).await.is_none());
    // The cancelled poll was dropped on the way. The live one is still parked.
    assert_eq!(broker.workflow_waiter_counts().await[&queue], 1);
    broker.return_reserved_poller(reserved).await;

    let run_key = RunKey::new();
    let mut task = workflow_task(&queue, run_key);
    task.sticky_preferred = Some(WorkerIdentity("sticky".into()));
    broker.publish_workflow_task(task, None).await;
    let taken = sticky.await.unwrap().unwrap().unwrap();
    assert_eq!(taken.queued_task().unwrap().run_key, run_key);
    assert!(!normal.is_finished());
    normal.abort();
}
