//! What the tasks of a run do: the deadlines when they are due, and the hand-over of work to
//! matching once the change that brought it is durable.
//!
//! The CHASM engine keeps the deadlines of all runs and sleeps until the next one. Its sweeper
//! runs up to 32 side by side, and those that are due at once share their appends. What a due
//! deadline does to its run is a change like any other ([`FastPath::change`]).

use std::{sync::Weak, time::Duration};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use prost::Message as _;
use tokeira_chasm::{
    EngineComponent as _, ExecutionKey, MutableContext as _, ScheduledTask, Task as _,
    TaskValidity, VersionedTransition, task_type_id_for_fqn,
};
use tokeira_runtime::{
    NexusNamespaceResolver,
    chasm::{ChasmTimerSweeper, SideEffectExecutor, TimeoutEvaluator},
    record_speculative_timer_fired,
};
use tokeira_types::{NamespaceId, RunKey, TaskKind, Uuid};
use tokio_util::sync::CancellationToken;

use super::{
    Arc, FastPath, Step, WorkflowData, WorkflowRun, counted, take_state, workflow_archetype,
};
use crate::{
    matching::{Entry, Matching},
    nodes::place,
    record::ROOT,
    residents::Stage,
    workflow::{
        ActivityDispatch, RunTimeout, WorkflowTaskDispatch, activity_dispatch_type,
        workflow_task_dispatch_type,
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

/// Does what is due in a run. The sweeper calls it.
struct Deadlines(Weak<FastPath>);

#[async_trait]
impl TimeoutEvaluator for Deadlines {
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        _: i64,
    ) -> Result<Option<(VersionedTransition, Option<i64>)>> {
        match self.0.upgrade() {
            Some(fast) => fast.run_deadlines(key).await,
            None => Ok(None),
        }
    }
}

impl FastPath {
    /// Do what is due in the run `key`, and say when it needs that next, and by which version.
    /// `None` if there is no such run.
    ///
    /// If it can't be done now, for example because the store takes no changes, it is due again
    /// after a pause. That is not the same for all runs, so that they don't come back all at once.
    async fn run_deadlines(
        self: &Arc<Self>,
        key: &ExecutionKey,
    ) -> Result<Option<(VersionedTransition, Option<i64>)>> {
        let (log, run) = place(key)?;
        let done = self.do_what_is_due(key, log, run).await;
        let Some((version, mut next)) = self.next_deadline(log, run) else {
            return Ok(None);
        };
        if let Err(error) = done {
            let pause = 1_000 + run.0.as_u128() % 4_000;
            next = Some(self.engine.now() + pause as i64 * 1_000_000);
            // The writer says itself that the store takes nothing.
            let passes = error
                .downcast_ref::<tonic::Status>()
                .is_some_and(|status| status.code() == tonic::Code::Unavailable);
            if !passes {
                tracing::warn!(?key, %error, "a deadline of a workflow has failed. It is tried again");
            }
        }
        Ok(Some((version, next)))
    }

    /// The version of a run and its earliest deadline. A run that has closed has none.
    fn next_deadline(&self, log: u8, run: RunKey) -> Option<(VersionedTransition, Option<i64>)> {
        let table = self.logs.residents().table(log);
        let resident = table.get(run)?;
        let root = &resident.nodes().get(ROOT)?.metadata;
        let runs = *resident.stage() == Stage::Running;
        let next = runs.then(|| root.outbox.earliest_pure_deadline()).flatten();
        Some((root.versioned_transition, next))
    }

    async fn do_what_is_due(
        self: &Arc<Self>,
        key: &ExecutionKey,
        log: u8,
        run: RunKey,
    ) -> Result<()> {
        let closes = self.due_tasks(log, run).iter().any(times_the_run_out);
        let guard = match closes {
            true => self.lock_to_close(key).await?,
            false => self.lock(key).await?,
        };
        let mut due = self.due_tasks(log, run);
        // The end of the run can have come during the wait. It stays due, and is the next to be
        // done.
        due.retain(|task| closes || !times_the_run_out(task));
        if due.is_empty() {
            return Ok(());
        }
        self.change_locked(
            guard,
            key,
            |run, ctx| {
                let registry = self.engine.registry();
                let archetype = workflow_archetype();
                let data = std::mem::replace(run, WorkflowRun::from_data(WorkflowData::default()));
                let mut data = data.into_data().encode_to_vec();
                for task in &due {
                    // Each is judged by what those before it have made of the run.
                    let valid = registry.validate_task(archetype, &data, task, &*ctx)?;
                    if valid == TaskValidity::Valid {
                        data = registry.execute_pure(archetype, &data, task, ctx)?;
                    }
                    ctx.resolve_task(task.id);
                }
                *run = WorkflowRun::from_data(WorkflowData::decode(&*data)?);
                Ok(Step::Commit((take_state(run)?, run.close_event()?)))
            },
            // Of all that a deadline can do, only a close concerns the callers of updates. That
            // it goes on in another run is in its event.
            |fast, (state, close)| async move {
                fast.tell_events(&state, close.as_slice(), None).await;
            },
        )
        .await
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

/// Whether the deadline `task` closes its run. No other one does.
fn times_the_run_out(task: &ScheduledTask) -> bool {
    task.task_type_id == task_type_id_for_fqn(RunTimeout::FQN)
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
        let dispatch = WorkflowTaskDispatch::decode(&task.payload)?;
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
        self.matching.push(&queue, entry);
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
        let dispatch = ActivityDispatch::decode(&task.payload)?;
        let queue = (namespace_of(key)?, dispatch.task_queue, TaskKind::Activity);
        let entry = Entry::Activity {
            key: key.clone(),
            activity_id: dispatch.activity_id,
            scheduled_event_id: dispatch.scheduled_event_id,
            attempt: dispatch.attempt,
            stamp: dispatch.stamp,
        };
        self.matching.push(&queue, entry);
        Ok(())
    }
}

pub(super) fn namespace_of(key: &ExecutionKey) -> Result<NamespaceId> {
    let namespace = Uuid::parse_str(&key.namespace_id);
    Ok(NamespaceId(namespace.with_context(|| {
        format!("the namespace of an execution is {:?}", key.namespace_id)
    })?))
}
