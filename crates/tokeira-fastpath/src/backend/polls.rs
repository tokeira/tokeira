//! Workers that wait for tasks, and the start of the task that one of them gets.
//!
//! Only the wait belongs to the worker's call. Once a poll has taken a task from its queue, it has
//! the only copy of it, so somebody looks after it also if the worker has gone or its time is
//! over. A start that is on its way is carried through. If nobody is left to get the started task,
//! its start-to-close timeout brings it back, as it does for an answer that is lost on its way. A
//! start that was never sent isn't made, and the task goes back into its queue.

use std::{mem, pin::Pin, time::Duration};

use anyhow::{Result, anyhow};
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    ActivityStartMode, ActivityStartRequest, Command, HistoryEventKind, ResetStickyRequest,
    StartWorkflowTaskRequest, WorkerVersionStamp, WorkflowState, merge_priority,
};
use tokeira_runtime::{
    KernelRejected, PriorityBacklogStats, StartedActivityTask, StartedWorkflowTask,
    WorkflowActivation, continue_as_new_advice_policy, decisions::poll_stamp,
    poller_scaling::PollMatch,
};
use tokeira_types::{
    ActivityTaskToken, Headers, LogicalTaskSeq, NamespaceId, Payloads, QueueKey, RunKey,
    StickyAffinity, TaskKind, Uuid, WorkerIdentity, WorkerTaskClass, WorkerTaskOrigin,
    WorkflowTaskToken,
};
use tokio::time::{Instant, timeout_at};

use super::{
    Arc, EPOCH, FastPath, NotOnFastPath, Step, WorkflowRun, bytes_of_history, carried_through,
    decided, is_missing, open_state, place, refusal, rejection, state_of, take_state,
};
use crate::{
    matching::{Entry, Popped, QueueId, Queued, queue_id},
    workflow::{attempt_waiting, task_waiting, time_for_attempt},
};

/// How long the start of a task may take after the end of the wait for one. v1.32.0 ends that wait
/// a second before the worker's own deadline, and so does the edge. A task that comes at the last
/// moment can still be started by then (`returnEmptyTaskTimeBudget`, `matching_engine.go:3049`,
/// `physical_task_queue_manager.go:41 @ v1.32.0`).
const TIME_TO_START: Duration = Duration::from_secs(1);

/// The time of a worker's poll.
struct Wait {
    ends: Instant,
    /// No task is taken after this, which is [`Self::ends`]. A poll that doesn't want to wait has
    /// none.
    deadline: Option<Instant>,
    has_looked: bool,
}

impl Wait {
    fn new(timeout: Duration) -> Self {
        let ends = Instant::now() + timeout;
        Self {
            ends,
            deadline: (!timeout.is_zero()).then_some(ends),
            has_looked: false,
        }
    }

    /// What `start` comes to, or `None` if that takes too long. If the start was sent by then, it
    /// goes on, and nobody has the task until it times out. Otherwise the task goes back into its
    /// queue ([`FastPath::or_back`]). The worker is told of none in either case.
    async fn for_start<T>(
        &self,
        start: impl Future<Output = Result<Option<T>>>,
    ) -> Result<Option<T>> {
        let started = timeout_at(self.ends + TIME_TO_START, start).await;
        started.unwrap_or(Ok(None))
    }
}

impl FastPath {
    /// Wait for `timeout` at most until there is a workflow task in `queue`, and start it. If
    /// there is none but a query, that is the answer, as `PollWorkflowTaskQueue` has either
    /// (`matching_engine.go:672-770 @ v1.32.0`). The start may take a second longer.
    ///
    /// `leave` ends the wait for a task early, and not the start of one, as in v1.32.0
    /// (`outstandingPollers`, `matching_engine.go:3049-3073 @ v1.32.0`).
    ///
    /// A `sticky` poll names the sticky queue of its worker and gets only what is in that one
    /// (`matching_engine.go:702-714 @ v1.32.0`).
    pub async fn poll_workflow_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        sticky: bool,
        identity: WorkerIdentity,
        timeout: Duration,
        leave: impl Future<Output = ()> + Send,
    ) -> Result<Option<WorkflowActivation>> {
        // The build that an unversioned worker says it has belongs to this call, and the start is
        // carried out elsewhere.
        let stamp = poll_stamp(queue);
        let mut wait = Wait::new(timeout);
        if !self.admit_poll(queue, &wait).await? {
            return Ok(None);
        }
        tokio::pin!(leave);
        while let Some(popped) = self.next(queue, &mut wait, leave.as_mut()).await? {
            let (queued, starting) = match popped {
                Popped::Query(query) => return Ok(Some(WorkflowActivation::QueryTask(*query))),
                Popped::Task(queued, starting) => (queued, starting),
            };
            let (fast, queue, identity, stamp) =
                (self.clone(), queue.clone(), identity.clone(), stamp.clone());
            let started = wait.for_start(carried_through(async move {
                // The task counts as waiting until its start has ended.
                let _starting = starting;
                fast.start_workflow_task(queued, &queue, sticky, identity, stamp)
                    .await
            }));
            if let Some(started) = started.await? {
                return Ok(Some(WorkflowActivation::WorkflowTask(started)));
            }
        }
        Ok(None)
    }

    /// Wait for `timeout` at most until there is an activity task in `queue`, and start it. The
    /// start may take a second longer. `leave` ends the wait early, for example because another
    /// part of the server has a task for the same poll.
    pub async fn poll_activity_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        timeout: Duration,
        leave: impl Future<Output = ()> + Send,
    ) -> Result<Option<StartedActivityTask>> {
        let stamp = poll_stamp(queue);
        let mut wait = Wait::new(timeout);
        if !self.admit_poll(queue, &wait).await? {
            return Ok(None);
        }
        tokio::pin!(leave);
        while let Some(popped) = self.next(queue, &mut wait, leave.as_mut()).await? {
            // Only workflow queues have queries.
            let Popped::Task(queued, starting) = popped else {
                continue;
            };
            let (fast, queue, identity, stamp) =
                (self.clone(), queue.clone(), identity.clone(), stamp.clone());
            let started = wait.for_start(carried_through(async move {
                let _starting = starting;
                fast.start_activity_task(queued, &queue, identity, stamp)
                    .await
            }));
            if let Some(started) = started.await? {
                return Ok(Some(started));
            }
        }
        Ok(None)
    }

    /// Wait until the fast path serves, and say whether it does before the end of `wait`. A poll
    /// that it can't answer is refused.
    async fn admit_poll(&self, queue: &QueueKey, wait: &Wait) -> Result<bool> {
        // v1.32.0 gives each version of a worker deployment a queue of its own, and a queue
        // without a version gives its tasks to the workers of the current one
        // (`getPhysicalQueuesForAdd`, `task_queue_partition_manager.go:2122-2265 @ v1.32.0`). One
        // queue for each name can't answer such a poll.
        if queue.deployment.is_some() || queue.build_id.is_some() {
            return Err(NotOnFastPath {
                feature: "worker versioning",
            }
            .into());
        }
        let serves = timeout_at(wait.ends, self.ready()).await;
        serves.map_or(Ok(false), |ready| ready.map(|()| true))
    }

    /// What comes to `queue` next. `None` if that takes until the end of `wait`, or if `leave`
    /// comes first.
    async fn next(
        &self,
        queue: &QueueKey,
        wait: &mut Wait,
        leave: Pin<&mut (impl Future<Output = ()> + Send)>,
    ) -> Result<Option<Popped>> {
        // Without a wait there is one look. A queue can be full of tasks that nobody needs any
        // more, or that can't be started.
        if mem::replace(&mut wait.has_looked, true) && wait.deadline.is_none() {
            return Ok(None);
        }
        let (id, deadline) = (queue_id(queue), wait.deadline);
        tokio::select! {
            // To take a task is the last thing that `pop` does. So ending its wait here can't
            // lose one, and one that is there goes before `leave`. After a stop none can start.
            biased;
            reason = self.logs.until_stopped() => Err(refusal(reason.into())),
            popped = self.matching.pop(&id, deadline) => Ok(popped),
            () = leave => Ok(None),
        }
    }

    /// Start the workflow task that `queued` names. `None` if nobody needs that any more, or if
    /// it can't be done ([`Self::or_back`]).
    ///
    /// The kernel ends the run's stickiness if a worker starts its task from another queue than
    /// the sticky one. If a sticky worker has got the task of a run that isn't sticky any more,
    /// the task isn't started. Its schedule-to-start timeout brings it to the normal queue
    /// (`ObsoleteMatchingTask`, `recordworkflowtaskstarted/api.go:138-149 @ v1.32.0`).
    ///
    /// All updates that the run has and nobody has answered go with a task that a worker has
    /// polled, also one that a heartbeat has left with the worker before it
    /// (`includeAlreadySent`, `recordworkflowtaskstarted/api.go:452-457 @ v1.32.0`).
    async fn start_workflow_task(
        self: &Arc<Self>,
        queued: Box<Queued>,
        queue: &QueueKey,
        sticky: bool,
        identity: WorkerIdentity,
        stamp: Option<WorkerVersionStamp>,
    ) -> Result<Option<StartedWorkflowTask>> {
        let Entry::Workflow {
            key, logical_seq, ..
        } = &queued.entry
        else {
            return Ok(None);
        };
        let advice_policy = continue_as_new_advice_policy();
        let log_is_back = self.logs.takes_again(place(key)?.0);
        let started = self
            .change(
                key,
                |run, ctx| {
                    let state = state_of(run)?;
                    if sticky && sticky_of(state).is_none() {
                        return Ok(Step::Keep(None));
                    }
                    // The start can make a first attempt of it, which keeps this one's timeout.
                    let task = state.pending_workflow_task.as_ref();
                    let attempt = task.map_or(1, |task| task.attempt);
                    let request = StartWorkflowTaskRequest {
                        advice_policy,
                        worker_version: stamp,
                        logical_seq: LogicalTaskSeq(*logical_seq),
                        worker_identity: identity.clone(),
                        request_id: Uuid::new_v4().to_string(),
                        history_size_bytes: bytes_of_history(run)?,
                        // A queue without versions has none to move the run to or to tell it of.
                        deployment_transition: None,
                        deployment_transition_revision_number: None,
                        target_version_changed_enabled: advice_policy
                            .target_version_changed_enabled,
                        target_revision_number: 0,
                        target_deployment_version: None,
                        polled_task_queue: queue.task_queue.clone(),
                        now: self.now(),
                    };
                    let command = Command::WorkflowTaskStarted(request);
                    Ok(needed(decided(run, command, ctx))?
                        .map_or(Step::Keep(None), |started| Step::Commit((started, attempt))))
                },
                |fast, (transition, attempt)| async move {
                    let state = &transition.next_state;
                    if let Some(task) = &state.pending_workflow_task {
                        fast.updates.send(state.run_key, task.logical_seq.0, true);
                    }
                    fast.tell(&transition).await;
                    Some((transition.next_state, attempt))
                },
            )
            .await;
        let Some((state, attempt)) = self.or_back(queue, queued, started, log_is_back)? else {
            return Ok(None);
        };
        let mut task = started_workflow_task(&state, identity, queue)?;
        let (seq, first) = (task.token.logical_seq, state.workflow_task_timeout);
        task.workflow_task_timeout = time_for_attempt(state.run_key, seq, first, attempt);
        Ok(Some(task))
    }

    /// Start the attempt of an activity that `queued` names. `None` if nobody needs that any
    /// more, or if it can't be done ([`Self::or_back`]).
    async fn start_activity_task(
        self: &Arc<Self>,
        queued: Box<Queued>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        worker_version: Option<WorkerVersionStamp>,
    ) -> Result<Option<StartedActivityTask>> {
        let Entry::Activity {
            key,
            activity_id,
            scheduled_event_id,
            ..
        } = &queued.entry
        else {
            return Ok(None);
        };
        let log_is_back = self.logs.takes_again(place(key)?.0);
        let started = self
            .change(
                key,
                |run, ctx| {
                    if !needs(state_of(run)?, &queued.entry) {
                        return Ok(Step::Keep(None));
                    }
                    let schedule = Schedule::read(run, *scheduled_event_id)?;
                    let request = ActivityStartRequest {
                        request_id: Some(Uuid::new_v4()),
                        activity_id: activity_id.clone(),
                        identity,
                        principal: None,
                        deployment: None,
                        worker_version,
                        mode: ActivityStartMode::Poll,
                        now: self.now(),
                    };
                    let started = run.start_activity(request, ctx).map(Box::new);
                    Ok(
                        needed(started.map_err(rejection))?.map_or(Step::Keep(None), |started| {
                            Step::Commit((started, schedule))
                        }),
                    )
                },
                |fast, (transition, schedule)| async move {
                    fast.tell(&transition).await;
                    Some((transition.next_state, schedule))
                },
            )
            .await;
        // The entry says which activity, and it may go back into its queue.
        let activity_id = activity_id.clone();
        match self.or_back(queue, queued, started, log_is_back)? {
            Some((state, schedule)) => {
                started_activity_task(&state, &activity_id, schedule, queue).map(Some)
            }
            None => Ok(None),
        }
    }

    /// What became of the start of `queued`. If the run's log takes nothing for now, or the store
    /// has refused what this start writes, the run still needs the task, and only the queue can
    /// bring it. So it goes back after a pause, to the place that it had, and the poll goes on to
    /// the next one (`matching_engine.go:848-857 @ v1.32.0`). That one can be of another log. A run
    /// that is gone needs no task.
    ///
    /// A start that fails because the run is damaged will always fail. In its queue, the task
    /// would stand in front of all others, so it is dropped (`nonRetryableErrorsDropTask`,
    /// `matching_engine.go:785-792 @ v1.32.0`). The next start of the server brings it again.
    ///
    /// `log_is_back` is of before the start ([`Logs::takes_again`]).
    ///
    /// [`Logs::takes_again`]: crate::serving::Logs::takes_again
    fn or_back<T>(
        &self,
        queue: &QueueKey,
        queued: Box<Queued>,
        started: Result<Option<T>>,
        log_is_back: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Option<T>> {
        let error = match started {
            Err(error) if is_missing(&error) => return Ok(None),
            Err(error) => error,
            started => return started,
        };
        let (task, why) = (&queued.entry, format!("{error:#}"));
        // Everything that isn't a status is a defect or damage.
        let status = error.downcast_ref::<tonic::Status>();
        match status.map_or(tonic::Code::Internal, tonic::Status::code) {
            // The worker has gone before the start was on its way.
            tonic::Code::Cancelled => {
                let key = queued.entry.key().clone();
                self.matching.unpop(&queue_id(queue), *queued);
                self.keep_needed(&key);
                return Err(error);
            }
            tonic::Code::Internal | tonic::Code::DataLoss => {
                tracing::error!(?task, why, "dropped a task, because it can't be started");
            }
            // The writer says itself that it takes nothing.
            tonic::Code::Unavailable => self.back_later(queue, queued, log_is_back),
            _ => {
                tracing::warn!(
                    ?task,
                    why,
                    "the start of a task was refused. It is tried again"
                );
                self.back_later(queue, queued, log_is_back);
            }
        }
        Ok(None)
    }

    /// Put a task back into its queue whose next start is likely to be refused as well. It waits
    /// aside there, longer each time, but if the log of its run takes nothing, at most until it
    /// does again.
    fn back_later(
        &self,
        queue: &QueueKey,
        mut queued: Box<Queued>,
        log_is_back: impl Future<Output = ()> + Send + 'static,
    ) {
        let (key, pause) = (queued.entry.key().clone(), queued.pauses.next());
        let aside = self.matching.put_aside(&queue_id(queue), *queued);
        self.keep_needed(&key);
        // The pause can take seconds, and doesn't keep the fast path from going.
        let logs = self.logs.clone();
        tokio::spawn(async move {
            // After a stop, the next server finds the task in the run.
            if logs.pause(pause, log_is_back).await.is_ok() {
                aside.ends();
            }
        });
    }

    /// Take the tasks of the run `key` out of their queues that it doesn't need any more, by what
    /// memory has. That is for tasks that somebody else than the run's latest change has queued:
    /// the change that has made one needless can have come before it was there.
    pub(super) fn keep_needed(&self, key: &ExecutionKey) {
        let Ok((_, run)) = place(key) else {
            return;
        };
        // A run that is gone needs no task. One that can't be read has none that can start.
        let read = || take_state(&mut self.loaded(key).ok()?.run).ok();
        self.matching.keep(run, read, |state, entry| {
            state.as_ref().is_some_and(|state| needs(state, entry))
        });
    }

    /// End a run's stickiness (`ResetStickyTaskQueue`). A closed run is answered as completed
    /// (`resetstickytaskqueue/api.go:34-45 @ v1.32.0`), and one that isn't sticky isn't changed.
    ///
    /// A task that is in the sticky queue already gets to no worker of that one any more. Its
    /// schedule-to-start timeout brings it to the normal one.
    pub async fn reset_sticky_task_queue(self: &Arc<Self>, run_key: RunKey) -> Result<()> {
        let key = self.key_of(run_key).await?;
        let reset = Command::ResetSticky(ResetStickyRequest { now: self.now() });
        self.apply_unless(&key, reset, |run| {
            let state = open_state(run)?;
            Ok(sticky_of(state).is_none().then(|| state.clone()))
        })
        .await
        .map(drop)
    }

    /// Forget the sticky queue of a worker that shuts down (`ForceUnloadTaskQueuePartition` in
    /// `ShutdownWorker`, `workflow_handler.go:3050-3061 @ v1.32.0`). No run changes. Their next
    /// tasks find nobody at that queue and go to the normal one.
    pub fn unload_sticky_task_queue(&self, namespace_id: NamespaceId, sticky_queue: &str) {
        let id: QueueId = (namespace_id, sticky_queue.to_owned(), TaskKind::Workflow);
        self.matching.unload(&id);
    }

    /// Whether the worker whose poll of `queue` has got `matched` should poll more or less
    /// (`PollerScalingDecision`). A queue here isn't partitioned, so it sees what v1.32.0's root
    /// partition sees.
    pub fn poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        poll_started: Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        self.matching
            .scaling_decision(&queue_id(queue), matched, poll_started, recent_pollers)
    }

    /// Count a match in `queue` that the worker's own limit delays, once there is a task. The
    /// caller drops this when the delay ends.
    pub async fn observe_worker_rate_limit(&self, queue: &QueueKey) {
        self.matching.observe_rate_limit(&queue_id(queue)).await;
    }

    /// How much waits in `queue` for each priority, and with `rates` how fast tasks come and go.
    #[must_use]
    pub fn task_queue_stats(&self, queue: &QueueKey, rates: bool) -> PriorityBacklogStats {
        self.matching.stats(&queue_id(queue), rates)
    }
}

/// Whether a worker can start `entry` as the run is in `state`. If not, it never can.
///
/// In a sticky queue is no task of a run that isn't sticky any more. Its schedule-to-start timeout
/// brings it to the normal queue.
pub(super) fn needs(state: &WorkflowState, entry: &Entry) -> bool {
    match entry {
        Entry::Workflow {
            logical_seq,
            sticky,
            ..
        } => {
            state.is_open()
                && (!sticky || sticky_of(state).is_some())
                && task_waiting(state, LogicalTaskSeq(*logical_seq)).is_some()
        }
        Entry::Activity {
            activity_id,
            scheduled_event_id,
            attempt,
            stamp,
            ..
        } => {
            let activity = (activity_id.as_str(), *scheduled_event_id);
            attempt_waiting(state, activity, *attempt, *stamp).is_some()
        }
    }
}

/// What the kernel makes of the start of a task, or `None` if it refuses it. Then somebody has
/// started the task already, or the run doesn't need it any more.
fn needed<T>(started: Result<T>) -> Result<Option<T>> {
    match started {
        Ok(started) => Ok(Some(started)),
        Err(error) if error.is::<KernelRejected>() => Ok(None),
        Err(error) => Err(error),
    }
}

/// The sticky queue that a run's next task goes to, if it is sticky (`IsStickyTaskQueueSet`,
/// `mutable_state_impl.go:1461 @ v1.32.0`). An empty name is none.
pub(super) fn sticky_of(state: &WorkflowState) -> Option<&StickyAffinity> {
    state
        .sticky
        .as_ref()
        .filter(|sticky| !sticky.sticky_queue.0.is_empty())
}

/// The workflow task of `state`, which has started, for its worker.
///
/// It is a sticky match if the run is still sticky after the start. Then the worker gets only the
/// history since the last task it had (`recordworkflowtaskstarted/api.go:273-278,419 @ v1.32.0`).
/// A start from another queue than the sticky one has ended the stickiness, so a task from the
/// normal queue always comes with the whole history.
pub(super) fn started_workflow_task(
    state: &WorkflowState,
    worker_identity: WorkerIdentity,
    queue: &QueueKey,
) -> Result<StartedWorkflowTask> {
    let pending = state
        .pending_workflow_task
        .as_ref()
        .ok_or_else(|| anyhow!("a run has no workflow task after its start"))?;
    let (Some(started_event_id), Some(started_time)) =
        (pending.started_event_id, pending.started_at)
    else {
        return Err(anyhow!("a workflow task hasn't started after its start"));
    };
    Ok(StartedWorkflowTask {
        scheduled_task_queue: state.current_workflow_task_queue().clone(),
        advice: pending.advice.clone(),
        run_key: state.run_key,
        run_id: state.run_id,
        workflow_id: state.workflow_id.clone(),
        task_queue: state.task_queue.clone(),
        previous_started_event_id: state.previous_started_event_id,
        last_event_id_at_start: state.last_event_id,
        is_sticky_match: sticky_of(state).is_some(),
        scheduled_time: pending.scheduled_at,
        started_time,
        workflow_task_timeout: time_for_attempt(
            state.run_key,
            pending.logical_seq,
            state.workflow_task_timeout,
            pending.attempt,
        ),
        worker_identity,
        target_worker_deployment_version_changed: pending.target_worker_deployment_version_changed,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id,
            attempt: pending.attempt,
            shard_epoch: EPOCH,
        },
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            state.task_queue.clone(),
            WorkerTaskClass::Workflow,
        ),
    })
}

/// What an activity is called with. Only the event that scheduled it has that, as in v1.32.0
/// (`GetActivityScheduledEvent`, `mutable_state_impl.go:1582 @ v1.32.0`).
#[derive(Debug, Clone)]
pub(super) struct Schedule {
    pub(super) input: Payloads,
    pub(super) header: Option<Headers>,
}

impl Schedule {
    fn read(run: &WorkflowRun, scheduled_event_id: i64) -> Result<Self> {
        match run.event(scheduled_event_id)?.map(|event| event.kind) {
            Some(HistoryEventKind::ActivityTaskScheduled { input, header, .. }) => {
                Ok(Self { input, header })
            }
            _ => Err(anyhow!(
                "event {scheduled_event_id} hasn't scheduled an activity, but the run's state \
                 says so"
            )),
        }
    }
}

/// The attempt of `activity_id` that has started in `state`, for its worker.
pub(super) fn started_activity_task(
    state: &WorkflowState,
    activity_id: &str,
    schedule: Schedule,
    queue: &QueueKey,
) -> Result<StartedActivityTask> {
    let not_started = || anyhow!("activity {activity_id} hasn't started after its start");
    let activity = state.activities.get(activity_id).ok_or_else(not_started)?;
    Ok(StartedActivityTask {
        replayed: false,
        priority: merge_priority(state.priority.as_ref(), activity.priority.as_ref()),
        run_key: state.run_key,
        run_id: state.run_id,
        activity_id: activity.activity_id.clone(),
        activity_type: activity.activity_type.clone(),
        task_queue: queue.task_queue.clone(),
        token: ActivityTaskToken {
            run_key: state.run_key,
            activity_id: activity.activity_id.clone(),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            shard_epoch: EPOCH,
        },
        input: schedule.input,
        attempt: activity.attempt,
        workflow_id: state.workflow_id.0.clone(),
        workflow_type: state.workflow_type.0.clone(),
        header: schedule.header,
        retry_policy: activity.retry_policy.clone(),
        heartbeat_details: activity.heartbeat_details.clone(),
        scheduled_time: activity.scheduled_at,
        current_attempt_scheduled_time: activity.current_attempt_scheduled_at,
        started_time: activity.started_at.ok_or_else(not_started)?,
        schedule_to_close_timeout: activity.schedule_to_close_timeout,
        start_to_close_timeout: activity.start_to_close_timeout,
        heartbeat_timeout: activity.heartbeat_timeout,
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            queue.task_queue.clone(),
            WorkerTaskClass::Activity,
        ),
    })
}
