//! What a start still owes to the workflows that it has found: their deadlines, the tasks that no
//! worker had started, and what they do to other workflows.
//!
//! Calls don't wait for this. A run answers as soon as the logs serve, and what v1.32.0 would
//! have forgotten is left out whenever somebody reads it ([`super::load`]). So this goes on in the
//! background, one run of each log after the other. The tasks that have waited the longest come
//! first, and so do the deadlines that have passed the longest ago. Neither of the two waits for
//! the other, and none waits until all runs are looked through.

use std::sync::Weak;

use prost::Message as _;
use tokeira_chasm::{ChasmNode, EngineComponent as _, ExecutionKey};
use tokeira_runtime::chasm::RebuildStats;
use tokeira_storage::fast_path::LOGS;
use tokeira_types::RunKey;
use tokio::task::{JoinSet, yield_now};

use super::{Arc, FastPath, is_workflow, read_root};
use crate::{
    record::ROOT,
    residents::{Order, Resident, version_of},
    serving::Logs,
};

/// Wait until `logs` serve, and give the runs of `fast` then what they are owed.
pub(super) async fn resume(fast: Weak<FastPath>, logs: Arc<Logs>) {
    if logs.until_serving().await.is_err() {
        return;
    }
    let mut all = JoinSet::new();
    for log in 0..LOGS {
        let (fast, logs) = (fast.clone(), logs.clone());
        all.spawn(async move {
            tokio::join!(
                in_order(&fast, &logs, log, Order::Tasks),
                in_order(&fast, &logs, log, Order::Deadlines),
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
async fn in_order(fast: &Weak<FastPath>, logs: &Logs, log: u8, order: Order) -> RebuildStats {
    let mut stats = RebuildStats::default();
    loop {
        let next = logs.residents().table(log).next_found(order);
        let (Some(run), Some(fast)) = (next, fast.upgrade()) else {
            return stats;
        };
        fast.hand_out_found(log, run, &mut stats).await;
        drop(fast);
        // To read a run takes a while, and there can be many.
        yield_now().await;
    }
}

/// A run with what it owes from before this server had it.
struct Owing {
    key: ExecutionKey,
    /// Its root, without the tasks that changes of this server have brought.
    root: ChasmNode,
    /// The version that it has now.
    version: u64,
}

impl FastPath {
    /// Hand out what the run `run` of `log` owed when this server found it, as far as that isn't
    /// done: its tasks and its next deadline. That happens once for each run, however often this is
    /// called.
    ///
    /// The run can have changed since. The change has handed out its own tasks, so they aren't
    /// repeated here. Of the deadlines the engine keeps those of the newest version.
    async fn hand_out_found(&self, log: u8, run: RunKey, stats: &mut RebuildStats) {
        let Some(Owing { key, root, version }) = self.owing(log, run) else {
            return;
        };
        let now = self.engine.now();
        self.engine
            .rebuild_execution(&key, &root, now, &*self.dispatch, stats)
            .await;
        let table = self.logs.residents().table(log);
        let is_now = table.get(run).map(Resident::version);
        drop(table);
        // A change that has come meanwhile can have looked for the tasks before they were there.
        if is_now != Some(version) {
            self.keep_needed(&key);
        }
    }

    fn owing(&self, log: u8, run: RunKey) -> Option<Owing> {
        let (mut owing, found, inherited) = {
            let mut table = self.logs.residents().table(log);
            let found = table.hand_out(run)?;
            // The deliveries of callbacks go on with the run that owes them.
            let resident = table.get(run).filter(|resident| is_workflow(resident))?;
            let owing = Owing {
                key: resident.key()?.clone(),
                root: resident.nodes().get(ROOT)?.clone(),
                version: resident.version(),
            };
            (owing, found, resident.inherited())
        };
        let tasks = &mut owing.root.metadata.outbox.side_effect_tasks;
        tasks.retain(|task| version_of(task) <= found);
        if inherited {
            // A change since then has begun with what is left after this.
            match read_root(run, &owing.root, inherited) {
                Ok(run) => owing.root.data = Some(run.into_data().encode_to_vec()),
                Err(error) => {
                    tracing::error!(key = ?owing.key, %error, "a workflow can't be resumed");
                    return None;
                }
            }
        }
        Some(owing)
    }
}
