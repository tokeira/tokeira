//! What a start still owes to the workflows that it has found: their deadlines, the tasks that no
//! worker had started, and what they do to other workflows.
//!
//! Calls don't wait for this. A run answers as soon as the logs serve, and what v1.32.0 would
//! have forgotten is left out whenever somebody reads it ([`load`]). So this goes on in the
//! background, one run after the other, and those that have waited the longest come first.

use std::sync::Weak;

use prost::Message as _;
use tokeira_chasm::{ChasmNode, EngineComponent as _, ExecutionKey};
use tokeira_kernel::WorkflowState;
use tokeira_runtime::chasm::RebuildStats;
use tokeira_storage::fast_path::LOGS;
use tokeira_types::RunKey;
use tokio::task::yield_now;

use super::{
    Arc, FastPath,
    debts::{self, Debt},
    is_workflow, load, take_state,
};
use crate::{record::ROOT, residents::Stage, serving::Logs, workflow::nanos};

/// Wait until `logs` serve, and give the runs of `fast` then what they are owed.
pub(super) async fn resume(fast: Weak<FastPath>, logs: Arc<Logs>) {
    if logs.until_serving().await.is_err() {
        return;
    }
    // There can be many of either kind, and neither waits for the other.
    tokio::join!(run_again(&fast, &logs), pay_debts(&fast, &logs));
}

/// The workflows' runs of a log that are at `stage`. The deliveries of their callbacks go on with
/// the run that owes them.
fn runs_at(logs: &Logs, log: u8, stage: &Stage) -> Vec<RunKey> {
    let table = logs.residents().table(log);
    let runs = table
        .runs()
        .filter(|(_, resident)| resident.stage() == stage && is_workflow(resident));
    runs.map(|(run, _)| run).collect()
}

/// Have the runs that have closed do what they owe to other workflows. An earlier server can have
/// done it, and what it was done to shows that.
async fn pay_debts(fast: &Weak<FastPath>, logs: &Logs) {
    for log in 0..LOGS {
        for run in runs_at(logs, log, &Stage::Owing) {
            let found = {
                let table = logs.residents().table(log);
                let resident = table.get(run);
                resident.and_then(|it| Some((it.key()?.clone(), load(run, it))))
            };
            let Some((key, loaded)) = found else {
                continue;
            };
            match loaded.and_then(|loaded| Ok(loaded.run.post_close()?)) {
                Ok(owed) => {
                    for effect in owed {
                        debts::begin(fast.clone(), key.clone(), effect, Debt::Inherited);
                    }
                }
                Err(error) => {
                    tracing::error!(?key, %error, "what a workflow owes to others can't be read");
                }
            }
            yield_now().await;
        }
    }
}

/// Give the runs that go on their deadlines and tasks back.
async fn run_again(fast: &Weak<FastPath>, logs: &Logs) {
    let mut runs = Vec::new();
    for log in 0..LOGS {
        for run in runs_at(logs, log, &Stage::Running) {
            if let Some((_, root)) = as_calls_see_it(logs, log, run) {
                runs.push((due_at(&root), log, run));
            }
            // To decode a run takes a while, and there can be many.
            yield_now().await;
        }
    }
    runs.sort_unstable();
    let mut stats = RebuildStats::default();
    for (_, log, run) in runs {
        let Some(fast) = fast.upgrade() else {
            return;
        };
        // It may have changed or ended by now. If one of its tasks is handed over twice, only the
        // first worker can start it.
        if let Some((key, Read { root, .. })) = as_calls_see_it(logs, log, run) {
            let now = fast.engine.now();
            fast.engine
                .rebuild_execution(&key, &root, now, &*fast.dispatch, &mut stats)
                .await;
        }
        drop(fast);
        yield_now().await;
    }
    tracing::info!(
        deadlines = stats.timers_armed,
        tasks = stats.effects_dispatched,
        "the fast path has resumed the workflows that it found"
    );
}

/// A running run with what its state says.
struct Read {
    root: ChasmNode,
    state: WorkflowState,
}

/// The run without what a start forgets. `None` if it doesn't run any more.
fn as_calls_see_it(logs: &Logs, log: u8, run: RunKey) -> Option<(ExecutionKey, Read)> {
    let (key, mut root, loaded) = {
        let table = logs.residents().table(log);
        let resident = table.get(run)?;
        if *resident.stage() != Stage::Running {
            return None;
        }
        let root = resident.nodes().get(ROOT)?.clone();
        (resident.key()?.clone(), root, load(run, resident))
    };
    match loaded.and_then(|mut loaded| Ok((take_state(&mut loaded.run)?, loaded.run))) {
        Ok((state, run)) => {
            root.data = Some(run.into_data().encode_to_vec());
            Some((key, Read { root, state }))
        }
        Err(error) => {
            tracing::error!(?key, %error, "a workflow can't be resumed");
            None
        }
    }
}

/// Since when the run has needed something: since its oldest task waits for a worker, or else
/// since its earliest deadline or until then.
fn due_at(run: &Read) -> i64 {
    let task = run.state.pending_workflow_task.iter();
    let task = task
        .filter(|task| task.started_event_id.is_none())
        .map(|task| task.scheduled_at);
    let activities = run.state.activities.values();
    let activities = activities
        .filter(|activity| activity.started_at.is_none())
        .map(|it| it.current_attempt_scheduled_at.unwrap_or(it.scheduled_at));
    let outbox = &run.root.metadata.outbox;
    let waits = task.chain(activities).min().map(nanos);
    waits
        .filter(|_| !outbox.side_effect_tasks.is_empty())
        .or_else(|| outbox.earliest_pure_deadline())
        .unwrap_or(i64::MAX)
}
