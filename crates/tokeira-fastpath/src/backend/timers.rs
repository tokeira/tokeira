//! What the tasks of a run do: the deadlines when they are due, and the hand-over of work to
//! matching once the change that brought it is durable.
//!
//! The CHASM engine keeps the deadlines of all runs and sleeps until the next one. Its sweeper then
//! says which runs have something due. That is done here, for some runs at a time ([`Turns`]).
//! What a due deadline does to its run is a change like any other ([`FastPath::change`]).
//!
//! **A log that takes nothing holds up no other one.** A deadline whose append is in doubt waits,
//! and those of the other logs go on.

use std::{
    collections::hash_map::{self, HashMap},
    sync::{Mutex, Weak},
    time::Duration,
};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use prost::Message as _;
use tokeira_chasm::{
    EngineComponent as _, ExecutionKey, MutableContext as _, ScheduledTask, Task as _,
    TaskValidity, VersionedTransition,
};
use tokeira_runtime::{
    NexusNamespaceResolver,
    chasm::{ChasmTimerSweeper, SideEffectExecutor, TimeoutEvaluator},
    record_speculative_timer_fired,
};
use tokeira_storage::fast_path::LOGS;
use tokeira_types::{NamespaceId, RunKey, TaskKind, Uuid};
use tokio::{
    sync::{Semaphore, SemaphorePermit, watch},
    task::yield_now,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{
    Arc, FastPath, Step, WorkflowData, WorkflowRun, at, counted,
    debts::{Next, Work, passes, spawn},
    take_state, unless_missing, workflow_archetype,
};
use crate::{
    matching::{Entry, Matching},
    nodes::place,
    record::ROOT,
    residents::Stage,
    workflow::{
        ActivityDispatch, WorkflowTaskDispatch, activity_dispatch_type, workflow_task_dispatch_type,
    },
};

/// Have the deadlines of the workflows done when they are due, until `cancel` or the logs' stop.
pub(super) fn run(fast: &Arc<FastPath>, cancel: CancellationToken) {
    let sweeper = ChasmTimerSweeper::new(fast.engine.clone()).with_evaluator(
        workflow_archetype(),
        Arc::new(Deadlines(Arc::downgrade(fast))),
    );
    let logs = fast.logs.clone();
    tokio::spawn(async move {
        // The sweeper also looks through all deadlines at times, in case one has failed. Here a
        // deadline that fails is set again, so nothing has to look.
        tokio::select! {
            () = sweeper.run(Duration::MAX, cancel) => {}
            _ = logs.until_stopped() => {}
        }
    });
}

/// How many deadlines are carried out at once, in all logs together. After a restart thousands can
/// be due, and each of them has its run in memory twice until it is durable. Those at once share
/// their appends.
const AT_ONCE: usize = 32;

/// Whose turn it is among the runs that something is due in, the first one that has asked first.
/// Each log has its share for itself, so one that takes nothing holds up no other.
pub(super) struct Turns([Semaphore; LOGS as usize]);

impl Default for Turns {
    fn default() -> Self {
        let share = || Semaphore::new(AT_ONCE / usize::from(LOGS));
        Self(std::array::from_fn(|_| share()))
    }
}

impl Turns {
    async fn next(&self, log: u8) -> SemaphorePermit<'_> {
        let turn = self.0[usize::from(log)].acquire().await;
        turn.expect("nobody closes the semaphore")
    }
}

/// The runs that something is due in. Each has one job, which hears of the versions of its run in
/// which something is due.
///
/// A run whose end is overdue can wait a long time for it, as long as one of its calls to others
/// is under way. Until then every change of the run comes with the same deadline once more.
#[derive(Default)]
pub(super) struct Jobs {
    runs: Mutex<HashMap<RunKey, watch::Sender<VersionedTransition>>>,
    /// The run of each job that has begun.
    #[cfg(test)]
    begun: Mutex<Vec<RunKey>>,
}

impl Jobs {
    /// Something is due in `version` of `run`. If that has a job, it hears of it. If not, this
    /// gives what a new one hears.
    fn is_due(
        &self,
        run: RunKey,
        version: VersionedTransition,
    ) -> Option<watch::Receiver<VersionedTransition>> {
        match self.runs.lock().expect("jobs lock poisoned").entry(run) {
            hash_map::Entry::Occupied(job) => {
                job.get().send_replace(version);
                None
            }
            hash_map::Entry::Vacant(none) => {
                Some(none.insert(watch::Sender::new(version)).subscribe())
            }
        }
    }

    /// Whether the job of `run`, which hears `versions`, is done. It isn't if something has come
    /// since it has looked at them.
    fn is_done(&self, run: RunKey, versions: &watch::Receiver<VersionedTransition>) -> bool {
        let mut jobs = self.runs.lock().expect("jobs lock poisoned");
        // Compared under the lock. What comes after this finds no job, and begins one.
        let done = !versions.has_changed().is_ok_and(|changed| changed);
        if done {
            jobs.remove(&run);
        }
        done
    }

    /// How many jobs have begun for `run`, and how many of them there are.
    #[cfg(test)]
    pub(super) fn of(&self, run: RunKey) -> (usize, usize) {
        let begun = self.begun.lock().expect("jobs lock poisoned");
        let begun = begun.iter().filter(|it| **it == run).count();
        let runs = self.runs.lock().expect("jobs lock poisoned");
        (
            begun,
            runs.get(&run).map_or(0, watch::Sender::receiver_count),
        )
    }
}

/// Has done what is due in a run. The sweeper calls it, and looks for the next deadlines only when
/// everything that was due is done. But an append can be in doubt for as long as its log is away,
/// and then no deadline of the other logs would come. So this begins the work and waits for none
/// of it.
struct Deadlines(Weak<FastPath>);

#[async_trait]
impl TimeoutEvaluator for Deadlines {
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        _: i64,
    ) -> Result<Option<(VersionedTransition, Option<i64>)>> {
        // The sweeper calls this for up to 32 runs, and for the next ones as soon as these are
        // through. Thousands can be due. Without this nobody else would have a turn until each of
        // them has its job.
        yield_now().await;
        let Some(fast) = self.0.upgrade() else {
            return Ok(None);
        };
        let (log, run) = place(key)?;
        let Some((version, _)) = fast.next_deadline(log, run) else {
            return Ok(None);
        };
        if let Some(versions) = fast.jobs.is_due(run, version) {
            #[cfg(test)]
            {
                let mut begun = fast.jobs.begun.lock().expect("jobs lock poisoned");
                begun.push(run);
            }
            let due = Due {
                key: key.clone(),
                log,
                run,
                versions,
            };
            spawn(self.0.clone(), due);
        }
        // This version of the run needs no other timer. The change that is to come sets one for
        // the next version.
        Ok(Some((version, None)))
    }
}

/// What is due in a run.
struct Due {
    key: ExecutionKey,
    log: u8,
    run: RunKey,
    /// The version of the run that has the deadline.
    versions: watch::Receiver<VersionedTransition>,
}

#[async_trait]
impl Work for Due {
    async fn attempt(&mut self, fast: &Arc<FastPath>) -> Result<Next> {
        // The attempt goes by what the run is then. So this covers all that has come until now.
        let version = *self.versions.borrow_and_update();
        if let Err(error) = fast.do_what_is_due(&self.key, self.log, self.run).await {
            if !passes(&error) {
                tracing::warn!(key = ?self.key, %error, "a deadline of a workflow has failed. It is tried again");
            }
            // It differs from run to run, so that they don't come back all at once. It doesn't get
            // longer, because thousands can wait for the end of an outage, and it is over for all
            // of them at the same time.
            let pause = 1_000 + self.run.0.as_u128() % 4_000;
            return Ok(Next::After(Duration::from_millis(pause as u64)));
        }
        Ok(match fast.next_deadline(self.log, self.run) {
            // Nothing has changed the run, so nothing has set a timer either.
            Some((now, Some(next))) if now == version => fast.at(at(next)),
            _ if fast.jobs.is_done(self.run, &self.versions) => Next::Done,
            _ => Next::After(Duration::ZERO),
        })
    }

    async fn moves_on(&mut self) {
        // It ends with an error only if the fast path has gone, and the job with it.
        let _ = self.versions.changed().await;
    }

    fn name(&self) -> String {
        format!("a deadline of {:?}", self.key)
    }
}

impl FastPath {
    /// The version of a run and its earliest deadline. `None` if it doesn't run any more, and then
    /// the engine keeps no entry for it.
    fn next_deadline(&self, log: u8, run: RunKey) -> Option<(VersionedTransition, Option<i64>)> {
        let table = self.logs.residents().table(log);
        let resident = table.get(run).filter(|it| *it.stage() == Stage::Running)?;
        let root = &resident.nodes().get(ROOT)?.metadata;
        let next = root.outbox.earliest_pure_deadline();
        Some((root.versioned_transition, next))
    }

    async fn do_what_is_due(
        self: &Arc<Self>,
        key: &ExecutionKey,
        log: u8,
        run: RunKey,
    ) -> Result<()> {
        let mut turn = Some(self.turns.next(log).await);
        let guard = self.lock(key).await?;
        // The run waits for one of its calls to others. Meanwhile the others have their turn.
        let in_line = async {
            drop(turn.take());
            let closing = self.closing(key).await?;
            turn = Some(self.turns.next(log).await);
            Ok((self.lock(key).await?, closing))
        };
        // Those that wait for their turn have none of this yet, and there can be thousands.
        let change = self.change_in_turn(
            guard,
            key,
            |changed, ctx| {
                let due = self.due_tasks(log, run);
                if due.is_empty() {
                    return Ok(Step::Keep(()));
                }
                let registry = self.engine.registry();
                let archetype = workflow_archetype();
                let empty = WorkflowRun::from_data(WorkflowData::default());
                let mut data = std::mem::replace(changed, empty)
                    .into_data()
                    .encode_to_vec();
                for task in &due {
                    // Each is judged by what those before it have made of the run.
                    let valid = registry.validate_task(archetype, &data, task, &*ctx)?;
                    if valid == TaskValidity::Valid {
                        data = registry.execute_pure(archetype, &data, task, ctx)?;
                    }
                    ctx.resolve_task(task.id);
                }
                *changed = WorkflowRun::from_data(WorkflowData::decode(&*data)?);
                Ok(Step::Commit((take_state(changed)?, changed.close_event()?)))
            },
            // Of all that a deadline can do, only a close concerns the callers of updates. That
            // it goes on in another run is in its event.
            |fast, (state, close)| async move {
                fast.tell_events(&state, close.as_slice(), None).await;
            },
            in_line,
        );
        // Somebody can have deleted it meanwhile.
        unless_missing(Box::pin(change).await).map(drop)
    }

    /// The tasks of a run whose time has come, the earliest first.
    fn due_tasks(&self, log: u8, run: RunKey) -> Vec<ScheduledTask> {
        let now = self.engine.now();
        let table = self.logs.residents().table(log);
        let Some(resident) = table.get(run).filter(|it| *it.stage() == Stage::Running) else {
            return Vec::new();
        };
        let tasks = resident
            .nodes()
            .get(ROOT)
            .into_iter()
            .flat_map(|root| &root.metadata.outbox.pure_tasks)
            .filter(|task| task.fire_at_unix_nanos.is_some_and(|at| at <= now));
        let mut due: Vec<_> = tasks.cloned().collect();
        due.sort_by_key(|task| {
            let from = task.id.versioned_transition;
            (
                task.fire_at_unix_nanos,
                from.transition_count,
                task.id.offset,
            )
        });
        due
    }
}

/// Puts workflow tasks into their queues.
pub(super) struct WorkflowTasks {
    pub(super) matching: Arc<Matching>,
    pub(super) names: Option<Arc<dyn NexusNamespaceResolver>>,
}

#[async_trait]
impl SideEffectExecutor for WorkflowTasks {
    fn task_type_id(&self) -> u32 {
        workflow_task_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        self.queue(key, WorkflowTaskDispatch::decode(&task.payload)?, None)
    }
}

impl WorkflowTasks {
    /// Queue the task of the run `key` that `dispatch` names. `before` is when an earlier server has
    /// done that, if one has.
    pub(super) fn queue(
        &self,
        key: &ExecutionKey,
        dispatch: WorkflowTaskDispatch,
        before: Option<Instant>,
    ) -> Result<()> {
        let namespace_id = namespace_of(key)?;
        if let Some(start_to_close) = dispatch.speculative_timeout {
            counted(self.names.as_ref(), namespace_id, move |name| {
                record_speculative_timer_fired(name, start_to_close);
            });
        }
        let mut queue = (namespace_id, dispatch.task_queue, TaskKind::Workflow);
        let mut sticky = false;
        // If the sticky worker doesn't poll any more, the task goes to the normal queue at once.
        // The run stays sticky until a worker starts the task there, which saves a change
        // (`StickyWorkerUnavailable`, `transfer_queue_active_task_executor.go:343-370 @ v1.32.0`).
        if let Some(normal) = dispatch.normal_task_queue {
            sticky = self.matching.has_poller(&queue);
            if !sticky {
                queue.1 = normal;
            }
        }
        let entry = Entry::Workflow {
            key: key.clone(),
            logical_seq: dispatch.logical_seq,
            sticky,
        };
        self.matching.push(&queue, place(key)?.1, entry, before);
        Ok(())
    }
}

/// Puts activity tasks into their queues.
pub(super) struct ActivityTasks {
    pub(super) matching: Arc<Matching>,
}

#[async_trait]
impl SideEffectExecutor for ActivityTasks {
    fn task_type_id(&self) -> u32 {
        activity_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        self.queue(key, ActivityDispatch::decode(&task.payload)?, None)
    }
}

impl ActivityTasks {
    /// Queue the task of the run `key` that `dispatch` names. `before` is when an earlier server has
    /// done that, if one has.
    pub(super) fn queue(
        &self,
        key: &ExecutionKey,
        dispatch: ActivityDispatch,
        before: Option<Instant>,
    ) -> Result<()> {
        let queue = (namespace_of(key)?, dispatch.task_queue, TaskKind::Activity);
        let entry = Entry::Activity {
            key: key.clone(),
            activity_id: dispatch.activity_id,
            scheduled_event_id: dispatch.scheduled_event_id,
            attempt: dispatch.attempt,
            stamp: dispatch.stamp,
        };
        self.matching.push(&queue, place(key)?.1, entry, before);
        Ok(())
    }
}

pub(super) fn namespace_of(key: &ExecutionKey) -> Result<NamespaceId> {
    let namespace = Uuid::parse_str(&key.namespace_id);
    Ok(NamespaceId(namespace.with_context(|| {
        format!("the namespace of an execution is {:?}", key.namespace_id)
    })?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_has_one_job_that_hears_of_every_version() {
        let (jobs, run) = (Jobs::default(), RunKey(Uuid::from_u128(1)));
        let version = |count| VersionedTransition::new(1, count);
        let mut versions = jobs.is_due(run, version(1)).unwrap();
        // This one comes before the job has looked, so that covers it.
        assert!(jobs.is_due(run, version(2)).is_none());
        assert_eq!(*versions.borrow_and_update(), version(2));
        // And this one comes while the job is at work.
        assert!(jobs.is_due(run, version(3)).is_none());
        assert!(!jobs.is_done(run, &versions));
        assert_eq!(*versions.borrow_and_update(), version(3));
        assert!(jobs.is_done(run, &versions));
        assert!(jobs.runs.lock().unwrap().is_empty());
        assert!(jobs.is_due(run, version(4)).is_some());
    }
}
