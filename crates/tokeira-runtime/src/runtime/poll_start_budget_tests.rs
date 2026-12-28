//! A matched task's start runs on its own budget, not on what remains of the poll's wait.

use super::{
    repair_tests::{Point, Repo},
    timer_deadline_tests::{fixture_on, start},
    *,
};
use crate::test_clock::TestClock;
use tokeira_storage::InMemoryStore;

const WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const SLOW_START: std::time::Duration = std::time::Duration::from_secs(2);

async fn started_workflow() -> (Arc<Repo>, TokeiraRuntime<Repo>, QueueKey, RunKey) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let runtime = fixture_on(repo.clone(), clock).await;
    let request = start(&runtime, false);
    let run = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request).await.unwrap();
    (repo, runtime, queue, run)
}

/// Schedules one activity and returns its queue.
pub(super) async fn scheduled_activity() -> (Arc<Repo>, TokeiraRuntime<Repo>, QueueKey) {
    let (repo, runtime, queue, _) = started_workflow().await;
    let first = runtime
        .poll_workflow_task(queue.clone(), WorkerIdentity("worker".into()), WAIT)
        .await
        .unwrap()
        .unwrap();
    let mut completion = completion_inline_tests::completion(&first, false);
    completion.now = runtime.clock.now();
    completion.request.received_at = completion.now;
    completion.commands = vec![completion_eager_tests::schedule("slow", true)];
    runtime.complete_workflow_task(completion).await.unwrap();
    let activity_queue = QueueKey {
        task_kind: TaskKind::Activity,
        task_queue: TaskQueueName("activities".into()),
        ..queue
    };
    (repo, runtime, activity_queue)
}

#[test]
fn start_budget_is_ten_seconds_within_the_caller_deadline() {
    let now = tokio::time::Instant::now();
    let ten = std::time::Duration::from_secs(10);
    assert_eq!(polled_task_start_deadline(now, None), now + ten);
    let far = now + std::time::Duration::from_secs(60);
    assert_eq!(polled_task_start_deadline(now, Some(far)), now + ten);
    let near = now + std::time::Duration::from_secs(3);
    assert_eq!(polled_task_start_deadline(now, Some(near)), near);
}

#[tokio::test(start_paused = true)]
async fn activity_matched_as_the_wait_ends_still_starts() {
    let (repo, runtime, queue) = scheduled_activity().await;
    repo.slow(Point::Load, SLOW_START);
    let polled = runtime
        .poll_activity_task_within(
            queue,
            false,
            WorkerIdentity("worker".into()),
            WAIT,
            None,
            &super::fixed_poll_wait(WAIT),
        )
        .await;
    let task = polled
        .expect("the start has its own budget past the wait")
        .expect("the matched activity starts");
    assert_eq!(task.activity_id, "slow");
}

#[tokio::test(start_paused = true)]
async fn activity_start_never_runs_past_the_caller_deadline() {
    let (repo, runtime, queue) = scheduled_activity().await;
    repo.slow(Point::Load, SLOW_START);
    let caller_deadline = tokio::time::Instant::now() + WAIT + WAIT / 2;
    let polled = runtime
        .poll_activity_task_within(
            queue,
            false,
            WorkerIdentity("worker".into()),
            WAIT,
            Some(caller_deadline),
            &super::fixed_poll_wait(WAIT),
        )
        .await;
    assert!(
        !matches!(polled, Ok(Some(_))),
        "a start still running at the caller's deadline is abandoned"
    );
    assert_eq!(tokio::time::Instant::now(), caller_deadline);
}

#[tokio::test(start_paused = true)]
async fn workflow_task_matched_as_the_wait_ends_still_starts() {
    let (repo, runtime, queue, run) = started_workflow().await;
    repo.slow(Point::StatsLoad, SLOW_START);
    let polled = runtime
        .poll_workflow_activation_within(
            queue,
            None,
            false,
            WorkerIdentity("worker".into()),
            WAIT,
            None,
            &super::fixed_poll_wait(WAIT),
            std::future::pending(),
        )
        .await;
    let Some(WorkflowActivation::WorkflowTask(task)) =
        polled.expect("the start has its own budget past the wait")
    else {
        panic!("the matched workflow task starts");
    };
    assert_eq!(task.run_key, run);
}

#[tokio::test(start_paused = true)]
async fn workflow_task_start_never_runs_past_the_caller_deadline() {
    let (repo, runtime, queue, run) = started_workflow().await;
    repo.slow(Point::StatsLoad, SLOW_START);
    let caller_deadline = tokio::time::Instant::now() + WAIT + WAIT / 2;
    let polled = runtime
        .poll_workflow_activation_within(
            queue.clone(),
            None,
            false,
            WorkerIdentity("worker".into()),
            WAIT,
            Some(caller_deadline),
            &super::fixed_poll_wait(WAIT),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(polled, Ok(None)),
        "a start still running at the caller's deadline is abandoned"
    );
    assert_eq!(tokio::time::Instant::now(), caller_deadline);

    // It is as if the client had gone, so the next poll has the task at once.
    let next = runtime
        .poll_workflow_task(queue, WorkerIdentity("worker".into()), WAIT)
        .await;
    let next = next.unwrap().expect("the task waits for its lease to end");
    assert_eq!(next.run_key, run);
    assert_eq!(tokio::time::Instant::now(), caller_deadline);
}

#[tokio::test(start_paused = true)]
async fn activity_empty_offer_wait_can_be_woken_without_a_claim() {
    let (_, runtime, mut queue, _) = started_workflow().await;
    queue.task_kind = TaskKind::Activity;
    let wake = tokio::sync::Notify::new();
    let entered = tokio::time::Instant::now();
    let rewait = super::fixed_poll_wait(WAIT);
    let poll = runtime.poll_activity_task_until_woken(
        queue.clone(),
        false,
        WorkerIdentity("worker".into()),
        WAIT,
        None,
        &rewait,
        wake.notified(),
    );
    tokio::pin!(poll);
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(
            std::future::Future::poll(poll.as_mut(), cx).is_pending()
        ))
        .await
    );
    wake.notify_one();
    assert!(poll.await.unwrap().is_none());
    assert_eq!(entered.elapsed(), std::time::Duration::ZERO);
    // A woken wait is not a poll timeout: the queue's poll success rate keeps
    // its no-evidence value rather than recording a failure.
    let poll_success_rate = runtime
        .delivery_metrics
        .peek_snapshot()
        .queues
        .get(&queue)
        .map_or(1.0, |metrics| metrics.poll_success_rate);
    assert_eq!(poll_success_rate, 1.0);
}

#[tokio::test(start_paused = true)]
async fn activity_wake_during_start_keeps_the_acquired_offer() {
    let (repo, runtime, queue) = scheduled_activity().await;
    let (entered, release) = repo.pause(Point::Load);
    let wake = tokio::sync::Notify::new();
    let rewait = super::fixed_poll_wait(WAIT);
    let poll = runtime.poll_activity_task_until_woken(
        queue.clone(),
        false,
        WorkerIdentity("worker".into()),
        WAIT,
        None,
        &rewait,
        wake.notified(),
    );
    let arrival = async {
        entered.await.unwrap();
        wake.notify_one();
        release.send(()).unwrap();
    };
    let (response, ()) = tokio::join!(poll, arrival);
    assert_eq!(response.unwrap().unwrap().activity_id, "slow");
    assert!(
        runtime
            .poll_activity_task(queue, WorkerIdentity("worker".into()), WAIT)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn a_workflow_poll_whose_queue_moves_still_answers_its_matched_task() {
    let (repo, runtime, queue, run) = started_workflow().await;
    let (entered, release) = repo.pause(Point::StatsLoad);
    let moved = tokio::sync::Notify::new();
    let rewait = super::fixed_poll_wait(WAIT);
    let poll = runtime.poll_workflow_activation_within(
        queue,
        None,
        false,
        WorkerIdentity("worker".into()),
        WAIT,
        None,
        &rewait,
        moved.notified(),
    );
    let departure = async {
        entered.await.unwrap();
        moved.notify_one();
        release.send(()).unwrap();
    };
    let (answer, ()) = tokio::join!(poll, departure);
    assert!(matches!(
        answer.unwrap(),
        Some(WorkflowActivation::WorkflowTask(task)) if task.run_key == run
    ));
}

// The poll can take one more task as its queue moves. When the run refuses that task,
// the poll ends rather than waiting for a queue that gets no more tasks here.
#[tokio::test(start_paused = true)]
async fn a_workflow_poll_ends_when_its_queue_moves() {
    let (_, runtime, queue, _) = started_workflow().await;
    let worker = WorkerIdentity("worker".into());
    let first = runtime
        .poll_workflow_task(queue.clone(), worker.clone(), WAIT)
        .await
        .unwrap()
        .unwrap();
    let started_already = DispatchableWorkflowTask {
        run_key: first.run_key,
        logical_seq: first.token.logical_seq,
        queue: queue.clone(),
        sticky_preferred: None,
        normal_queue: None,
        sticky_deadline: None,
        priority: None,
        order: None,
    };
    let rewait = super::fixed_poll_wait(WAIT);
    let entered = tokio::time::Instant::now();
    // The poll sees the task or the move first, by chance. The rounds cover both.
    for _ in 0..16 {
        let moved = tokio::sync::Notify::new();
        let poll = runtime.poll_workflow_activation_within(
            queue.clone(),
            None,
            false,
            worker.clone(),
            WAIT,
            None,
            &rewait,
            // Like the router's future, it panics when it is awaited again after its end.
            async { moved.notified().await },
        );
        let departure = async {
            moved.notify_one();
            runtime
                .broker
                .publish_workflow_task(started_already.clone(), None)
                .await;
        };
        let (answer, ()) = tokio::join!(poll, departure);
        assert!(answer.unwrap().is_none());
    }
    assert!(
        entered.elapsed() < WAIT,
        "no poll waited for the end of its time"
    );
    let poll_success_rate = runtime
        .delivery_metrics
        .peek_snapshot()
        .queues
        .get(&queue)
        .map_or(1.0, |metrics| metrics.poll_success_rate);
    assert_eq!(
        poll_success_rate, 1.0,
        "a move is no poll that found no work"
    );
}
