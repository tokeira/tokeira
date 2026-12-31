//! What a change costs whose run has a history just under the limit of 50 MiB, or many tasks that
//! wait, and how long a start needs to bring many workflows back.
//!
//! These are measurements, for a release build and by hand. The runtime of each test has one
//! thread, so it has one core. The figures compare one state of the code with another. They say
//! nothing about a server.
//!
//! ```bash
//! cargo nextest run --release -p tokeira-fastpath --run-ignored only --no-capture -E 'test(large)'
//! ```

use std::{future::poll_fn, hint::black_box, task::Poll, time::Instant};

use tokeira_chasm::ChasmNode;
use tokeira_kernel::HistoryEventKind;
use tokeira_storage::{
    ExpectedVersion, NodeWrite,
    codec::{decode_workflow_state, encode_history_events, encode_workflow_state},
};
use tokio::task::yield_now;

use super::*;
use crate::{
    record::{Change, NodeChange, Record},
    testing::workflows::schedule_activity,
    workflow::Batch,
    writer::Entry,
};

const HISTORY: usize = 49 * 1024 * 1024;
/// How often each thing is done. The figures are the median and the longest time.
const TIMES: usize = 21;

/// The median of these times and the longest.
fn figures(mut times: Vec<Duration>) -> String {
    times.sort_unstable();
    let (median, longest) = (times[times.len() / 2], times[times.len() - 1]);
    format!("{median:>10.2?}, at most {longest:>10.2?}")
}

/// How long `what` takes, again and again.
fn timed<T>(mut what: impl FnMut() -> T) -> String {
    let times = (0..TIMES).map(|_| {
        let begun = Instant::now();
        let made = what();
        let took = begun.elapsed();
        drop(black_box(made));
        took
    });
    figures(times.collect())
}

impl Server {
    /// The root of [`WORKFLOW`], and how many changes the run has had.
    async fn root(&self) -> (u8, ChasmNode, u64) {
        let run = run_key(WORKFLOW, RUN);
        let key = self.key_of(run).await.unwrap();
        let (log, _) = place(&key).unwrap();
        let table = self.logs().residents().table(log);
        let it = table.get(run).unwrap();
        (log, it.nodes()[ROOT].clone(), it.version())
    }

    /// Give [`WORKFLOW`] so many more signals, which have so many bytes together. That is one
    /// change here, because each signal would take longer than the one before it.
    async fn grows(&self, bytes: usize, signals: usize) {
        let run = run_key(WORKFLOW, RUN);
        self.nudge("the first").await;
        let events = self.history(run, 0, usize::MAX).await.unwrap();
        let is_signal = |kind: &HistoryEventKind| {
            matches!(kind, HistoryEventKind::WorkflowExecutionSignaled { .. })
        };
        let mut events = events.into_iter().map(|(event, _)| event);
        let mut signal = events.find(|event| is_signal(&event.kind)).unwrap();
        if let HistoryEventKind::WorkflowExecutionSignaled { input, .. } = &mut signal.kind {
            *input = payloads(&"x".repeat(bytes / signals));
        }

        let guard = self.lock(&self.key_of(run).await.unwrap()).await.unwrap();
        let (log, before, version) = self.root().await;
        let mut data = WorkflowData::decode(before.data.as_deref().unwrap()).unwrap();
        let mut state = decode_workflow_state(run, &data.state).unwrap();
        for signal_id in 0..signals {
            state.last_event_id += 1;
            signal.event_id = state.last_event_id;
            data.batches.push(Batch {
                events: encode_history_events(std::slice::from_ref(&signal)).unwrap(),
                principals: Vec::new(),
                signal_id: signal_id.to_string(),
            });
        }
        data.state = encode_workflow_state(&state).unwrap();
        let write = NodeWrite {
            encoded_path: ROOT.to_vec(),
            node: ChasmNode {
                metadata: before.metadata.clone(),
                data: Some(data.encode_to_vec()),
            },
            expected: ExpectedVersion::Absent,
        };
        let record = Record::Change(Change {
            run,
            version: version + 1,
            closes: None,
            nodes: vec![NodeChange::new(&write, Some(&before)).unwrap()],
        });
        let entry = Entry::change(record.frame().unwrap(), Some(guard));
        self.logs().write(log, entry).await.unwrap();
    }
}

/// Watches how long others keep the one thread to themselves.
struct Stalls {
    /// The longest time since somebody asked, and how many turns the watcher has had.
    seen: Arc<std::sync::Mutex<(Duration, u64)>>,
    task: JoinHandle<()>,
}

impl Stalls {
    fn new() -> Self {
        let seen = Arc::<std::sync::Mutex<(Duration, u64)>>::default();
        let noted = seen.clone();
        let mut before = Instant::now();
        // It is always ready. `yield_now` would let everybody else have several turns first.
        let task = tokio::spawn(poll_fn(move |cx| {
            let now = Instant::now();
            let (longest, turns) = &mut *noted.lock().unwrap();
            *longest = (*longest).max(now - before);
            *turns += 1;
            before = now;
            cx.waker().wake_by_ref();
            Poll::Pending
        }));
        Self { seen, task }
    }

    /// The longest one since the last time that somebody asked. The watcher learns of one only at
    /// its next turn, so it gets another one first.
    async fn take(&self) -> Duration {
        let turns = || self.seen.lock().unwrap().1;
        let before = turns();
        while turns() == before {
            yield_now().await;
        }
        std::mem::take(&mut self.seen.lock().unwrap().0)
    }

    /// What `change` gives, how long it takes, and the longest one in that time.
    async fn during<T>(&self, change: impl Future<Output = T>) -> (T, Duration, Duration) {
        self.take().await;
        let begun = Instant::now();
        let given = change.await;
        let took = begun.elapsed();
        (given, took, self.take().await)
    }
}

impl Drop for Stalls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// So many activities in the queue of a worker that never comes.
fn others(activities: usize) -> Vec<WorkflowCommand> {
    let others = (0..activities).map(|number| {
        let mut activity = schedule_activity();
        if let WorkflowCommand::ScheduleActivity {
            activity_id,
            task_queue,
            ..
        } = &mut activity
        {
            *activity_id = format!("activity-{number}");
            *task_queue = TaskQueueName(OTHERS.into());
        }
        activity
    });
    others.collect()
}

#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn a_change_of_a_run_with_a_large_history() {
    // The bytes of the history, in how many signals, and how many activities wait for a worker.
    let shapes = [
        (1024, 1, 0),
        (1024, 1, 1),
        (1024, 1, 10),
        (1024, 1, 100),
        (1024, 1, 500),
        (1024 * 1024, 10, 0),
        (1024 * 1024, 10, 100),
        (HISTORY, 49, 0),
        (HISTORY, 49, 100),
        (HISTORY, 40_000, 0),
    ];
    for (bytes, signals, activities) in shapes {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        server.complete(others(activities)).await;
        server.grows(bytes, signals).await;
        let (_, before, _) = server.root().await;

        let stalls = Stalls::new();
        let (mut changes, mut longest) = (Vec::new(), Vec::new());
        for signal_id in 0..TIMES {
            let signal = signal_request(&format!("timed {signal_id}"), server.now());
            let signal = server.signal(run_key(WORKFLOW, RUN), signal);
            let (signalled, took, stall) = stalls.during(signal).await;
            signalled.unwrap();
            changes.push(took);
            longest.push(stall);
        }
        drop(stalls);

        let (_, after, _) = server.root().await;
        let had = before.data.as_deref().unwrap();
        let has = after.data.as_deref().unwrap();
        let data = WorkflowData::decode(has).unwrap();
        let write = NodeWrite {
            encoded_path: ROOT.to_vec(),
            node: after.clone(),
            expected: ExpectedVersion::Absent,
        };
        assert!(
            NodeChange::new(&write, Some(&before))
                .unwrap()
                .bytes_after()
                == has.len()
        );
        eprintln!(
            "{} KiB in {} batches, {} tasks\n  a signal          {}\n  its longest stall  {}\n  \
             decoding the data  {}\n  encoding it        {}\n  comparing it       {}\n  \
             copying it         {}\n  decoding the state {}",
            had.len() / 1024,
            data.batches.len(),
            after.metadata.outbox.len(),
            figures(changes),
            figures(longest),
            timed(|| WorkflowData::decode(has).unwrap()),
            timed(|| data.encode_to_vec()),
            timed(|| NodeChange::new(&write, Some(&before)).unwrap()),
            timed(|| has.to_vec()),
            timed(|| decode_workflow_state(run_key(WORKFLOW, RUN), &data.state).unwrap()),
        );
    }
}

/// A worker's start of an activity needs the event that has scheduled it, for the input. Here
/// that is among the last ones.
#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn a_start_of_an_activity_late_in_a_large_history() {
    // The bytes of the history, in how many signals, and how many other activities are open.
    let shapes = [
        (1024, 1, 1),
        (1024, 1, 10),
        (1024, 1, 100),
        (1024 * 1024, 10, 0),
        (HISTORY, 49, 0),
        (HISTORY, 40_000, 0),
    ];
    for (bytes, signals, activities) in shapes {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        server.complete(others(activities)).await;
        server.grows(bytes, signals).await;

        let (mut starts, mut longest) = (Vec::new(), Vec::new());
        let mut scheduled = 0;
        for _ in 0..TIMES {
            server.task().await;
            server.complete(vec![schedule_activity()]).await;
            server.hands_out(QUEUE, TaskKind::Activity, 1).await;
            // It would keep the server from what it does by itself.
            let stalls = Stalls::new();
            let (started, took, stall) = stalls.during(server.activity_task()).await;
            drop(stalls);
            starts.push(took);
            longest.push(stall);

            let token = started.unwrap().token;
            scheduled = token.schedule_event_id;
            let done = request("complete", server.now());
            server
                .complete_activity(Attempt::Token(token), payloads("done"), None, done)
                .await
                .unwrap();
        }

        let (_, root, _) = server.root().await;
        let data = WorkflowData::decode(root.data.as_deref().unwrap()).unwrap();
        let batches = data.batches.len();
        let run = WorkflowRun::from_data(data);
        eprintln!(
            "{} KiB in {batches} batches, {activities} others open\n  a start            {}\n  \
             its longest stall  {}\n  finding the event  {}",
            root.data.unwrap().len() / 1024,
            figures(starts),
            figures(longest),
            timed(|| run.event(scheduled).unwrap().unwrap()),
        );
    }
}

/// Each of them has a task that waits for a worker, and no worker is there.
#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn a_start_with_a_large_number_of_workflows() {
    const WORKFLOWS: usize = 10_000;
    let server = Server::new();
    for number in 0..WORKFLOWS {
        let run = 1_000 + number as u128;
        let start = workflows::start_request(&format!("workflow-{number}"), run, server.now());
        server.send(start).await.unwrap();
    }
    let begun = Instant::now();
    let server = server.restarted().await;
    server.logs().ready().await.unwrap();
    let serves = begun.elapsed();
    server.hands_out(QUEUE, TaskKind::Workflow, WORKFLOWS).await;
    let all = begun.elapsed();
    eprintln!("{WORKFLOWS} workflows: calls after {serves:.2?}, the last task after {all:.2?}");
}
