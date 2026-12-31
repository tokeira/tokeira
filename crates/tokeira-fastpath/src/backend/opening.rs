//! What a start still owes to the workflows that it has found: their deadlines, the tasks that no
//! worker had started, and what they do to other workflows.
//!
//! Calls don't wait for this. A run answers as soon as the logs serve, and what v1.32.0 would
//! have forgotten is left out whenever somebody reads it ([`super::load`]). So this goes on in the
//! background, one run of each log after the other. The runs whose tasks have waited the longest
//! come first, and so do the deadlines that have passed the longest ago. Neither of the two waits
//! for the other, and none waits until all runs are looked through.
//!
//! **Each task gets its old place in its queue**, by the time at which it was added. A run has its
//! turn with all of its tasks, and those of others can belong between them. So the order in which
//! the runs come isn't the one in which workers get their tasks. It only says how soon a worker
//! gets anything. While this goes on, a worker can get a task before an older one that nobody has
//! come to yet.

use std::sync::Weak;

use async_trait::async_trait;
use prost::Message as _;
use tokeira_chasm::{
    ChasmNode, DispatchableTask, EngineComponent as _, ExecutionKey, ScheduledTask, Task as _,
};
use tokeira_runtime::chasm::{DispatchSink, RebuildStats};
use tokeira_storage::fast_path::LOGS;
use tokeira_types::RunKey;
use tokio::{
    task::{JoinSet, yield_now},
    time::Instant,
};

use super::{
    Arc, FastPath, OffsetDateTime, WorkflowState, is_workflow, read_root, take_state,
    timers::{ActivityTasks, WorkflowTasks},
};
use crate::{
    record::ROOT,
    residents::{Order, Resident, Stage, version_of},
    serving::Logs,
    workflow::{
        ActivityDispatch, WorkflowTaskDispatch, activity_dispatch_type, workflow_task_dispatch_type,
    },
};

/// Wait until `logs` serve, and give the runs of `fast` then what they are owed.
pub(super) async fn resume(fast: Weak<FastPath>, logs: Arc<Logs>) {
    if logs.until_serving().await.is_err() {
        return;
    }
    let Some(clocks) = fast.upgrade().map(|fast| Clocks::of(&fast)) else {
        return;
    };
    let mut all = JoinSet::new();
    for log in 0..LOGS {
        let (fast, logs) = (fast.clone(), logs.clone());
        all.spawn(async move {
            tokio::join!(
                in_order(&fast, &logs, log, Order::Tasks, clocks),
                in_order(&fast, &logs, log, Order::Deadlines, clocks),
            )
        });
    }
    let (mut deadlines, mut tasks) = (0, 0);
    while let Some(log) = all.join_next().await {
        let Ok((first, second)) = log else {
            tracing::error!("not all workflows of a log are resumed");
            continue;
        };
        deadlines += first.timers_armed + second.timers_armed;
        tasks += first.effects_dispatched + second.effects_dispatched;
    }
    tracing::info!(
        deadlines,
        tasks,
        "the fast path has resumed the workflows that it found"
    );
}

/// Hand out what the runs of `log` owe, one after the other in `order`.
async fn in_order(
    fast: &Weak<FastPath>,
    logs: &Logs,
    log: u8,
    order: Order,
    clocks: Clocks,
) -> RebuildStats {
    let mut stats = RebuildStats::default();
    loop {
        let next = logs.residents().table(log).next_found(order);
        let (Some(run), Some(fast)) = (next, fast.upgrade()) else {
            return stats;
        };
        fast.hand_out_found(log, run, clocks, &mut stats).await;
        drop(fast);
        // To read a run takes a while, and there can be many.
        yield_now().await;
    }
}

/// The two clocks at one moment. A run says by the one when its tasks were added, and a queue goes
/// by the other. Both are looked at only once, so what was added first is first in the queue.
#[derive(Clone, Copy)]
struct Clocks {
    queue: Instant,
    run: OffsetDateTime,
}

impl Clocks {
    fn of(fast: &FastPath) -> Self {
        Self {
            queue: Instant::now(),
            run: fast.now(),
        }
    }

    /// When `time` was. A clock that can't go so far back or ahead gives its present.
    fn in_queue(self, time: OffsetDateTime) -> Instant {
        let ago = self.run - time;
        let there = match ago.is_negative() {
            true => self.queue.checked_add(ago.unsigned_abs()),
            false => self.queue.checked_sub(ago.unsigned_abs()),
        };
        there.unwrap_or(self.queue)
    }
}

/// A run with what it owes from before this server had it.
struct Owing {
    key: ExecutionKey,
    /// Its root, without the tasks that changes of this server have brought.
    root: ChasmNode,
    /// The version that it has now.
    version: u64,
    /// What it says, if it goes on.
    state: Option<Box<WorkflowState>>,
}

impl FastPath {
    /// Hand out what the run `run` of `log` owed when this server found it, as far as that isn't
    /// done: its tasks and its next deadline. That happens once for each run, however often this is
    /// called.
    ///
    /// The run can have changed since. The change has handed out its own tasks, so they aren't
    /// repeated here. Of the deadlines the engine keeps those of the newest version.
    async fn hand_out_found(
        self: &Arc<Self>,
        log: u8,
        run: RunKey,
        clocks: Clocks,
        stats: &mut RebuildStats,
    ) {
        let Some(owing) = self.owing(log, run) else {
            return;
        };
        let (key, root) = (&owing.key, owing.root);
        let Some(state) = owing.state else {
            // It has finished, and waits for no time any more. The engine would keep an entry for
            // it nevertheless, and there can be many such runs.
            let tasks = root.metadata.outbox.side_effect_tasks.into_iter();
            let node_path = ROOT.to_vec();
            let tasks: Vec<_> = tasks
                .map(|task| DispatchableTask {
                    node_path: node_path.clone(),
                    task,
                })
                .collect();
            if tasks.is_empty() {
                return;
            }
            stats.effects_dispatched += tasks.len();
            // The first of it can be done before the last has begun.
            let begun = async {
                let owes = self.debt(key)?;
                self.dispatch.dispatch(key, tasks).await?;
                owes.done();
                anyhow::Ok(())
            };
            if let Err(error) = begun.await {
                tracing::error!(?key, %error, "what a finished workflow owes can't be begun");
            }
            return;
        };
        let back = Back {
            fast: self,
            state: &state,
            clocks,
        };
        let now = self.engine.now();
        self.engine
            .rebuild_execution(key, &root, now, &back, stats)
            .await;
        let table = self.logs.residents().table(log);
        let is_now = table.get(run).map(Resident::version);
        drop(table);
        // A change that has come meanwhile can have looked for the tasks before they were there.
        if is_now != Some(owing.version) {
            self.keep_needed(key);
        }
    }

    fn owing(&self, log: u8, run: RunKey) -> Option<Owing> {
        let (mut owing, found, inherited, goes_on) = {
            let mut table = self.logs.residents().table(log);
            let found = table.hand_out(run)?;
            // The deliveries of callbacks go on with the run that owes them.
            let resident = table.get(run).filter(|resident| is_workflow(resident))?;
            let owing = Owing {
                key: resident.key()?.clone(),
                root: resident.nodes().get(ROOT)?.clone(),
                version: resident.version(),
                state: None,
            };
            let goes_on = match resident.stage() {
                Stage::Running => true,
                Stage::Owing => false,
                // It has nothing left to do. A copy among the finished runs says that also of one
                // whose data still has the tasks of its close.
                Stage::Settled => return None,
                Stage::Cut { .. } | Stage::Aside(_) => return None,
            };
            (owing, found, resident.inherited(), goes_on)
        };
        let tasks = &mut owing.root.metadata.outbox.side_effect_tasks;
        tasks.retain(|task| version_of(task) <= found);
        if goes_on {
            let read = read_root(run, &owing.root, inherited)
                .and_then(|mut run| Ok((take_state(&mut run)?, run)));
            match read {
                Ok((state, run)) => {
                    owing.state = Some(Box::new(state));
                    // A change since then has begun with what is left after this.
                    if inherited {
                        owing.root.data = Some(run.into_data().encode_to_vec());
                    }
                }
                Err(error) => {
                    tracing::error!(key = ?owing.key, %error, "a workflow can't be resumed");
                    return None;
                }
            }
        }
        Some(owing)
    }
}

/// Puts the tasks of a run back into the queues in which an earlier server had them, and begins
/// everything else that the run asks for as a change does.
struct Back<'a> {
    fast: &'a FastPath,
    state: &'a WorkflowState,
    clocks: Clocks,
}

#[async_trait]
impl DispatchSink for Back<'_> {
    async fn dispatch(
        &self,
        key: &ExecutionKey,
        tasks: Vec<DispatchableTask>,
    ) -> anyhow::Result<()> {
        for each in tasks {
            match self.puts_back(key, &each.task) {
                Ok(true) => {}
                Ok(false) => self.fast.dispatch.dispatch(key, vec![each]).await?,
                // The others can go back all the same.
                Err(error) => {
                    tracing::error!(?key, %error, "a task doesn't get back into its queue");
                }
            }
        }
        Ok(())
    }
}

impl Back<'_> {
    /// Put `task` back into its queue, if it is one for a worker.
    fn puts_back(&self, key: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<bool> {
        let matching = self.fast.matching.clone();
        // The run waits for each of these. The engine has made sure of that.
        let before = |added: Option<OffsetDateTime>| {
            Some(added.map_or(self.clocks.queue, |added| self.clocks.in_queue(added)))
        };
        if task.task_type_id == workflow_task_dispatch_type() {
            let dispatch = WorkflowTaskDispatch::decode(&task.payload)?;
            let added = dispatch.waits_since(self.state);
            let names = self.fast.names.clone();
            let queues = WorkflowTasks { matching, names };
            queues.queue(key, dispatch, before(added))?;
        } else if task.task_type_id == activity_dispatch_type() {
            let dispatch = ActivityDispatch::decode(&task.payload)?;
            let added = dispatch.waits_since(self.state);
            ActivityTasks { matching }.queue(key, dispatch, before(added))?;
        } else {
            return Ok(false);
        }
        Ok(true)
    }
}
