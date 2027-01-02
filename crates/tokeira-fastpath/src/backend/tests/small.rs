//! What small workflows cost: the memory of one that waits, the processor's time for one that is
//! done at once, and how much longer an append takes that has copies.
//!
//! These are measurements, for a release build and by hand, one at a time. The runtime of each test
//! has one thread. The store is in memory, and what it does counts as well. The figures compare
//! one state of the code with another. They say nothing about a server.
//!
//! ```bash
//! cargo nextest run --release -p tokeira-fastpath --run-ignored only --no-capture -E 'test(small::)'
//! ```

use std::{future::pending, ops::Range, process::Command, time::Instant};

use tokeira_storage::fast_path::AppendError;
use tokeira_types::WorkflowTaskToken;
use tokio::task::JoinSet;

use super::*;
use crate::{
    residents::Residents,
    testing::workflows::{complete_workflow, completion_of, schedule_activity, start_request},
    writer::{CopySource, Room, RunCopy},
};

/// A tail that nothing is ever over.
const NEVER: TailBound = (1 << 40, 1 << 40);
/// One that is full soon, so that each append stores and trims.
const SOON: TailBound = (1024 * 1024, 4_096);

/// How many bytes this process has in memory, and how much of the processor's time it has had.
fn process() -> (i64, Duration) {
    let id = std::process::id().to_string();
    let mut ps = Command::new("ps");
    let answer = ps.args(["-o", "rss=,time=", "-p", &id]).output().unwrap();
    let said = String::from_utf8(answer.stdout).unwrap();
    let mut said = said.split_whitespace();
    let kib: i64 = said.next().unwrap().parse().unwrap();
    // Minutes and seconds, and hours before them if there are any.
    let parts = said.next().unwrap().split(':');
    let seconds = parts.fold(0.0, |sum, part| sum * 60.0 + part.parse::<f64>().unwrap());
    (kib * 1024, Duration::from_secs_f64(seconds))
}

/// The fast path with nothing between it and its store.
async fn plain(copies: Arc<dyn CopySource>) -> Arc<FastPath> {
    let store = Arc::new(InMemoryFastPathStore::default());
    let logs = Logs::new(store, copies, Residents::default(), || true);
    let config = FastPathConfig::default();
    let fast = FastPath::new(logs.clone(), config, HistoryWaitRegistry::default()).unwrap();
    logs.open();
    logs.ready().await.unwrap();
    fast
}

fn id(number: usize) -> String {
    format!("workflow-{number}")
}

impl FastPath {
    async fn starts(self: &Arc<Self>, workflow_id: &str, input: usize) {
        let start = StartRequest {
            input: payloads(&"x".repeat(input)),
            ..start_request(workflow_id, RUN, self.now())
        };
        self.start(start, None, None).await.unwrap();
    }

    /// The next task of any workflow.
    async fn next_task(self: &Arc<Self>) -> WorkflowTaskToken {
        let queue = queue_of(QUEUE, TaskKind::Workflow);
        let wait = Duration::from_secs(60);
        let polled = self.poll_workflow_task(&queue, false, worker(), wait, pending());
        task_of(polled.await.unwrap()).token
    }

    async fn completes(self: &Arc<Self>, token: WorkflowTaskToken, commands: Vec<WorkflowCommand>) {
        let request = completion_of(token, commands, self.now());
        let deployment = CompletionDeployment::default();
        let none = QueryAnswers::new();
        let completed = self.complete_workflow_task(request, deployment, None, none);
        completed.await.unwrap();
    }

    /// Workflow `number` starts, and one that has a task is done. The writer of the visibility
    /// records is as fast as that.
    async fn has_a_short_one(self: Arc<Self>, number: usize) {
        self.starts(&id(number), 100).await;
        let token = self.next_task().await;
        let run = token.run_key;
        self.completes(token, vec![complete_workflow()]).await;
        let key = self.key_of(run).await.unwrap();
        let (log, _) = place(&key).unwrap();
        self.logs.residents().table(log).visibility_written(run);
    }

    /// So many short ones, `at_once` at a time.
    async fn has_short_ones(self: &Arc<Self>, numbers: Range<usize>, at_once: usize) {
        let mut under_way = JoinSet::new();
        for number in numbers {
            if under_way.len() == at_once {
                under_way.join_next().await.unwrap().unwrap();
            }
            under_way.spawn(self.clone().has_a_short_one(number));
        }
        under_way.join_all().await;
    }

    /// The bytes in the logs, and those of the data of all runs.
    fn bytes(&self) -> (i64, i64) {
        let tables = (0..LOGS).map(|log| self.logs.residents().table(log));
        let bytes = tables.map(|table| {
            let data = table.runs().map(|(_, run)| run.data_bytes() as i64);
            (table.tail.bytes() as i64, data.sum::<i64>())
        });
        bytes.fold((0, 0), |sum, it| (sum.0 + it.0, sum.1 + it.1))
    }
}

#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn the_memory_of_a_workflow_that_waits() {
    const FIRST: usize = 20_000;
    const WORKFLOWS: usize = 100_000;
    /// How many start together. Otherwise what the store has for each segment would count much.
    const AT_ONCE: usize = 100;

    let what = std::env::var("WAITS_FOR").unwrap_or_else(|_| "a worker".into());
    let input = std::env::var("INPUT").map_or(100, |bytes| bytes.parse().unwrap());
    let fast = plain(Arc::new(Keeper::with_bound(NEVER.0, NEVER.1))).await;
    let wait = async |numbers: Range<usize>| {
        for first in numbers.clone().step_by(AT_ONCE) {
            let mut under_way = JoinSet::new();
            for number in first..first + AT_ONCE {
                let (fast, what) = (fast.clone(), what.clone());
                under_way.spawn(async move {
                    fast.starts(&id(number), input).await;
                    let command = match &*what {
                        "a worker" => return,
                        "a timer" => WorkflowCommand::StartTimer {
                            timer_id: "t1".into(),
                            fire_at: fast.now() + time::Duration::hours(1),
                        },
                        "an activity" => schedule_activity(),
                        other => panic!("no workflow here waits for {other}"),
                    };
                    let token = fast.next_task().await;
                    fast.completes(token, vec![command]).await;
                });
            }
            under_way.join_all().await;
        }
    };
    wait(0..FIRST).await;
    let (had, (logs_had, data_had)) = (process().0, fast.bytes());
    wait(FIRST..FIRST + WORKFLOWS).await;
    let (has, (logs, data)) = (process().0, fast.bytes());

    let each = |bytes: i64| bytes / WORKFLOWS as i64;
    let (all, in_logs, of_data) = (
        each(has - had),
        each(logs - logs_had),
        each(data - data_had),
    );
    eprintln!(
        "one that waits for {what}: {all} bytes, of which the store has {in_logs} for the log and \
         {of_data} are its data. That leaves {}",
        all - in_logs - of_data
    );
}

#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn the_time_of_a_short_workflow() {
    const FIRST: usize = 6_000;
    const WORKFLOWS: usize = 40_000;
    for at_once in [1, 20, 200, 1_000] {
        for (what, tail) in [("never stored", NEVER), ("stored once", SOON)] {
            let fast = plain(Arc::new(Keeper::with_bound(tail.0, tail.1))).await;
            fast.has_short_ones(0..FIRST, at_once).await;
            let (_, before) = process();
            let begun = Instant::now();
            let numbers = FIRST..FIRST + WORKFLOWS;
            fast.has_short_ones(numbers, at_once).await;
            let took = begun.elapsed() / WORKFLOWS as u32;
            let used = (process().1 - before) / WORKFLOWS as u32;
            let (logs, _) = fast.bytes();
            eprintln!(
                "{at_once:>5} at once, {what:<12}: {used:.1?} of the processor, {took:.1?} in \
                 all. The logs have {} KiB",
                logs / 1024
            );
        }
    }
}

/// Gives as many copies as a test wants with the next append, those that are due first.
#[derive(Debug)]
struct Asked {
    keeper: Keeper,
    wants: AtomicUsize,
    /// How many it gave, and how long it took for them.
    gave: Mutex<(usize, Duration)>,
}

impl CopySource for Asked {
    fn copies(&self, log: u8, residents: &Residents, room: Room) -> Vec<RunCopy> {
        let wants = self.wants.swap(0, Ordering::Relaxed);
        if wants == 0 {
            return Vec::new();
        }
        let (mut covers, mut last) = (0, None);
        for _ in 0..wants {
            let table = residents.table(log);
            let (from, run, resident) = table.next_needed(last).unwrap();
            covers += resident.uncovered_bytes();
            last = Some((from, run));
        }
        let begun = Instant::now();
        // It goes on until the copies cover one and a quarter times this.
        let changes = covers * 4 / 5;
        let copies = self.keeper.copies(log, residents, Room { changes, ..room });
        *self.gave.lock().unwrap() = (copies.len(), begun.elapsed());
        copies
    }

    fn refused(&self, _log: u8, runs: &[RunKey], why: &AppendError) {
        panic!("{} rows: {why}", runs.len());
    }
}

#[tokio::test]
#[ignore = "a measurement for a release build, run by hand"]
#[allow(clippy::print_stderr)] // What it measured, visible with `--no-capture`.
async fn the_time_of_an_append_with_copies() {
    const LOG: u8 = 1;
    const TIMES: usize = 101;
    let mut ids = (0..).map(id).filter(|id| log_of(id) == LOG);
    for wants in [0, 16, 200] {
        let source = Arc::new(Asked {
            keeper: Keeper::with_bound(0, 0),
            wants: 0.into(),
            gave: Mutex::default(),
        });
        let fast = plain(source.clone()).await;
        let (mut appends, mut copies) = (Vec::new(), Vec::new());
        for _ in 0..TIMES {
            for id in ids.by_ref().take(wants) {
                fast.starts(&id, 100).await;
                let token = fast.next_task().await;
                let run = token.run_key;
                fast.completes(token, vec![complete_workflow()]).await;
                fast.logs.residents().table(LOG).visibility_written(run);
            }
            // The change that these go with is that of a workflow which nobody works at.
            let start = StartRequest {
                task_queue: TaskQueueName(OTHERS.into()),
                ..start_request(&ids.next().unwrap(), RUN, fast.now())
            };
            source.wants.store(wants, Ordering::Relaxed);
            let begun = Instant::now();
            fast.start(start, None, None).await.unwrap();
            appends.push(begun.elapsed());
            let (gave, took) = std::mem::take(&mut *source.gave.lock().unwrap());
            assert_eq!(gave, wants);
            copies.push(took);
        }
        let figures = |mut times: Vec<Duration>| {
            times.sort_unstable();
            let (median, longest) = (times[TIMES / 2], times[TIMES - 1]);
            format!("{median:.1?}, at most {longest:.1?}")
        };
        eprintln!(
            "a start whose append has {wants:>3} copies: {}. Making them: {}",
            figures(appends),
            figures(copies)
        );
    }
}
