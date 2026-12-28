//! The lanes end with their runtime, once they have finished what they accepted.

use super::{
    repair_tests::{Point, Repo},
    tests::sample_start_request,
    *,
};

const LANES: usize = 4;

async fn others_run() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// A start is being committed when its caller's runtime goes. It gets its answer
/// and its workflow task all the same, and nothing is left after that.
#[tokio::test(start_paused = true)]
async fn a_lane_finishes_what_it_accepted_and_then_ends() {
    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    let repo = Arc::new(Repo::default());
    let store = Arc::downgrade(&repo);
    let (committing, go_on) = repo.pause(Point::Commit);
    let runtime = TokeiraRuntime::new(
        repo,
        LANES,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let broker = runtime.broker();
    let request = sample_start_request(None, None);
    let run_key = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let claim = runtime.pick_lane(run_key).reserve(run_key).unwrap();
    let start = Command::Start(request);
    let starting = tokio::spawn(claim.submit(start, false));
    committing.await.unwrap();

    drop(runtime);
    others_run().await;
    // This lane's dispatcher and its activation, and the caller.
    assert_eq!(tasks(), 3, "only the lane that has work goes on");
    go_on.send(()).unwrap();
    let started = starting.await.unwrap().unwrap();
    assert!(matches!(started, CommitResult::Applied { .. }));
    let worker = WorkerIdentity("worker".into());
    let task = broker
        .poll_workflow_task(&queue, &worker, std::time::Duration::ZERO)
        .await
        .unwrap();
    let Some(WorkflowPollResult::Queued(task, _)) = task else {
        panic!("the committed start has a workflow task");
    };
    assert_eq!(task.run_key, run_key);

    drop(broker);
    others_run().await;
    assert_eq!(tasks(), 0);
    assert!(store.upgrade().is_none(), "somebody still holds the store");
}
