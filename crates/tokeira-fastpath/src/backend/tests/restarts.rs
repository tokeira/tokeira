//! What becomes of the workflows if the server ends, and if the store can't be reached for a while.

use tokeira_runtime::WorkflowClosing;
use tokio::{task::JoinSet, time::sleep};

use super::*;
use crate::testing::workflows::{complete_workflow, schedule_activity, start_request};

impl Server {
    /// Start a workflow that has a second to do its work in.
    async fn begin_with_a_second(&self, workflow_id: &str) {
        let start = StartRequest {
            workflow_run_timeout: Some(time::Duration::seconds(1)),
            ..start_request(workflow_id, RUN, self.now())
        };
        self.send(start).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_restart_changes_nothing_and_brings_back_what_waits() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let timer = WorkflowCommand::StartTimer {
        timer_id: "t1".into(),
        fire_at: server.now() + time::Duration::seconds(60),
    };
    server.complete(vec![schedule_activity(), timer]).await;
    let waits = start_request("waits-for-a-worker", RUN, server.now());
    server.send(waits).await.unwrap();

    let runs = [WORKFLOW, "waits-for-a-worker"].map(|id| run_key(id, RUN));
    let all = async |server: &Server| {
        let mut all = Vec::new();
        for run in runs {
            let history = server.history(run, 0, usize::MAX).await.unwrap();
            all.push((server.load_run(run).await.unwrap(), history));
        }
        all
    };
    let before = all(&server).await;
    let server = server.restarted().await;
    assert_eq!(all(&server).await, before);

    assert_eq!(server.task().await.run_key, runs[1]);
    let terminate = server.terminate_request("terminate");
    server.terminate(runs[1], terminate).await.unwrap();
    assert_eq!(server.activity_task().await.unwrap().run_key, runs[0]);
    // The timer that was set before the restart.
    sleep(Duration::from_secs(60)).await;
    assert_eq!(server.task().await.run_key, runs[0]);
    let events = server.kinds().await;
    assert!(events.iter().any(|it| it == "TimerFired"), "{events:?}");
}

// Many tasks can wait at a start, and the oldest ones have waited the longest.
#[tokio::test(start_paused = true)]
async fn the_tasks_that_have_waited_the_longest_come_first_after_a_restart() {
    let server = Server::new();
    let ids: Vec<_> = (0..20).map(|n| format!("workflow-{n}")).collect();
    for id in &ids {
        let start = start_request(id, RUN, server.now());
        server.send(start).await.unwrap();
        sleep(Duration::from_millis(100)).await;
    }
    let server = server.restarted().await;
    for id in &ids {
        assert_eq!(server.task().await.workflow_id.0, *id);
    }
}

// v1.32.0 knows only in memory that a run is about to close (`workflowCloseAttempted`,
// `mutable_state_impl.go @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_restart_forgets_what_v1_32_0_has_only_in_memory() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.nudge("signal-1").await;
    let closes = async |server: &Server| server.try_complete(vec![complete_workflow()]).await;
    closes(&server).await.unwrap_err();
    server.task().await;
    let new = || signal_request("signal-2", server.now());
    let run = run_key(WORKFLOW, RUN);
    let error = server.signal(run, new()).await.unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");

    let signal = new();
    let events = server.kinds().await;
    let server = server.restarted().await;
    assert_eq!(server.kinds().await, events);
    server.signal(run, signal).await.unwrap();
    // The worker still has its task, and the signal comes first now.
    closes(&server).await.unwrap_err();
    server.task().await;
    closes(&server).await.unwrap();
}

// Nothing here looks at the store or at a clock without a reason.
#[tokio::test(start_paused = true)]
async fn an_idle_fast_path_doesnt_call_the_store() {
    let server = Server::new();
    server.begin_and_wait().await;
    let server = server.restarted().await;
    server.ready().await.unwrap();
    turns().await;
    let calls = server.calls.load(Ordering::Relaxed);
    sleep(Duration::from_secs(12 * 60 * 60)).await;
    assert_eq!(server.calls.load(Ordering::Relaxed), calls);
    server.nudge("nudge").await;
    // An append is one call.
    assert_eq!(server.calls.load(Ordering::Relaxed), calls + 1);
}

// Everything that falls due during an outage is done after it, and nobody hears of it before.
#[tokio::test(start_paused = true)]
async fn deadlines_that_fall_due_while_the_store_is_away_are_done_after_that() {
    let server = Server::new();
    let ids: Vec<_> = (0..40).map(|n| format!("workflow-{n}")).collect();
    for id in &ids {
        server.begin_with_a_second(id).await;
    }
    server.down.store(true, Ordering::Relaxed);
    let history = server.waits.receiver(run_key(&ids[0], RUN), 2).await;
    // Nobody knows whether these appends came through, so their callers wait. What comes to the
    // same logs after them is refused.
    let mut in_doubt = JoinSet::new();
    for id in &ids {
        let start = start_request(&format!("other-{id}"), RUN, server.now());
        let fast = server.fast.clone();
        in_doubt.spawn(async move { fast.start(start, None, None).await.unwrap() });
    }
    sleep(Duration::from_secs(600)).await;
    assert!(in_doubt.try_join_next().is_none());
    for id in &ids {
        let status = server.state_of(run_key(id, RUN)).await.status;
        assert_eq!(status, ExecutionStatus::Running);
    }
    assert!(!history.has_changed().unwrap());

    server.down.store(false, Ordering::Relaxed);
    // The longest pause of a deadline is five seconds, and so is the one of the writer.
    sleep(Duration::from_secs(11)).await;
    for id in &ids {
        let status = server.state_of(run_key(id, RUN)).await.status;
        assert_eq!(status, ExecutionStatus::TimedOut, "{id}");
    }
    assert!(history.has_changed().unwrap());
    assert_eq!(in_doubt.join_all().await.len(), ids.len());
}

// The client goes away while its start is on its way to the store. The start counts all the same,
// and so does what follows from it.
#[tokio::test(start_paused = true)]
async fn a_start_counts_also_if_its_client_has_gone() {
    let server = Server::new();
    server.ready().await.unwrap();
    server.down.store(true, Ordering::Relaxed);
    let (fast, start) = (server.fast.clone(), server.start_request());
    let client = tokio::spawn(async move { fast.start(start, None, None).await });
    turns().await;
    let run = run_key(WORKFLOW, RUN);
    assert!(server.load_run(run).await.unwrap().is_none());
    client.abort();
    assert!(client.await.unwrap_err().is_cancelled());
    server.down.store(false, Ordering::Relaxed);
    assert_eq!(server.task().await.run_key, run);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_says_so_to_everybody_who_waits() {
    let server = Server::new();
    server.ready().await.unwrap();
    let fast = server.fast.clone();
    let poll = tokio::spawn(async move {
        let queue = queue_of(QUEUE, TaskKind::Workflow);
        let (wait, never) = (Duration::from_secs(60), std::future::pending());
        fast.poll_workflow_task(&queue, false, worker(), wait, never)
            .await
    });
    turns().await;
    let began = Instant::now();
    server.logs().shut_down().await;
    let polled = poll.await.unwrap().map(drop);
    let started = server.send(server.start_request()).await.map(drop);
    for answer in [polled, started] {
        let error = answer.unwrap_err();
        let status = error.downcast_ref::<tonic::Status>().unwrap();
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    }
    assert_eq!(began.elapsed(), Duration::ZERO);
}
