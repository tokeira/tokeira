//! Work a schedule has decided and not finished.
//!
//! A pass publishes each start, and at most one cancel or terminate, in the
//! same step as the decision that chose it and before anything is sent. The
//! rest is split in two. [`ScheduleStore::send_start`] and
//! [`ScheduleStore::send_stop`] do all the waiting and change nothing in the
//! schedule. [`ScheduleEntry::finish_start`] folds one outcome into it.
//!
//! An executor that finds unfinished work sends it first, with the stored
//! IDs, before it takes a change, refreshes a run or decides anything else.
//! A driver that stops part way therefore loses no start, makes no second
//! one, and charges no second action.

use std::{collections::VecDeque, time::Duration as StdDuration};

use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_kernel::{
    CancelRequest, Reject, StartRequest, TerminateRequest, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};
use tokeira_storage::{CommitResult, RunRepository};
use tokeira_types::{ExecutionRef, IdentitySource, RequestContext, RequestId, RunId, RunKey};
use tokio_util::sync::CancellationToken;

use super::{
    BufferedAction, OverlapPolicy, ScheduleActionResult, ScheduleEntry, ScheduleStore,
    WorkflowExecution, WorkflowExecutionStatus, schedule_workflow_id,
    scheduled_workflow_search_attributes,
};
use crate::{
    ExecutionNotFound, KernelRejected, NotShardOwner, StartWorkflowResult, TokeiraRuntime,
};

// The scheduler sends through local activities, whose default options give
// each attempt 5 s and the whole send an hour, and double a wait of 1 s up
// to a minute (service/worker/scheduler/workflow.go:182-194 @ v1.32.0).
const ATTEMPT_LIMIT: Duration = Duration::seconds(5);
const SEND_LIMIT: Duration = Duration::HOUR;
const FIRST_WAIT: Duration = Duration::SECOND;
const LONGEST_WAIT: Duration = Duration::MINUTE;
// The catchup window never applies to a trigger or a backfill
// (service/worker/scheduler/workflow.go:1483-1488 @ v1.32.0).
const MANUAL_LIMIT: Duration = Duration::MINUTE;

/// A start that has been chosen and has no recorded outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DecidedStart {
    /// The override stays as the caller gave it, because only an explicit
    /// AllowAll drops the last result. The policy it resolved to at the
    /// decision survives as `tracked`
    /// (service/worker/scheduler/workflow.go:1499-1504 @ v1.32.0).
    pub(super) action: BufferedAction,
    /// Every attempt carries this ID, which is how a later one recognizes
    /// the run that an earlier one made.
    pub(super) request_id: RequestId,
    /// Every attempt proposes this run, so the store can never hold two of
    /// them, however late one arrives. A request ID alone is only compared
    /// within one run.
    pub(super) run_id: RunId,
    /// Whether the run holds the one slot that Skip and the buffering
    /// policies examine. AllowAll starts never do.
    pub(super) tracked: bool,
}

/// A cancel or terminate of the running workflows that has not finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DecidedStop {
    pub(super) terminate: bool,
    pub(super) request_id: RequestId,
}

/// What became of one start.
#[derive(Debug)]
pub(super) enum StartOutcome {
    Started {
        run: WorkflowExecution,
        /// When the answer arrived, which is what the scheduler reports as
        /// the start's actual time
        /// (service/worker/scheduler/activities.go:67-86 @ v1.32.0).
        actual_time: OffsetDateTime,
    },
    Refused,
}

/// The attempts left to one send.
#[derive(Debug)]
struct Attempts {
    deadline: OffsetDateTime,
    wait: Duration,
}

impl Attempts {
    fn begin(now: OffsetDateTime, limit: Duration) -> Self {
        Self {
            deadline: now.saturating_add(limit),
            wait: FIRST_WAIT,
        }
    }

    /// How long an attempt that begins now may take.
    fn limit(&self, now: OffsetDateTime) -> StdDuration {
        (self.deadline - now)
            .clamp(Duration::ZERO, ATTEMPT_LIMIT)
            .unsigned_abs()
    }

    /// Wait for the next attempt's turn. `false` means that there is none:
    /// it would begin after the deadline, or the schedule was deleted. The
    /// SDK gives up before a wait that would pass the deadline, not after it
    /// (`getRetryBackoffWithNowTime`, internal/internal_task_handlers.go in
    /// go.temporal.io/sdk v1.44.0, which v1.32.0 builds against).
    async fn next(&mut self, clock: &dyn Clock, gone: &CancellationToken) -> bool {
        if clock.now().saturating_add(self.wait) > self.deadline {
            return false;
        }
        let wait = self.wait.unsigned_abs();
        self.wait = self.wait.saturating_mul(2).min(LONGEST_WAIT);
        gone.run_until_cancelled(tokio::time::sleep(wait))
            .await
            .is_some()
    }
}

/// How long to keep trying a start whose turn begins at `now`. An automatic
/// start is worth making until its catchup window ends, but always gets one
/// full attempt (service/worker/scheduler/workflow.go:1483-1496 @ v1.32.0).
fn start_limit(entry: &ScheduleEntry, action: &BufferedAction, now: OffsetDateTime) -> Duration {
    if action.manual {
        return MANUAL_LIMIT;
    }
    let deadline = action
        .schedule_time
        .saturating_add(entry.policies.catchup_window);
    (deadline - now).clamp(ATTEMPT_LIMIT, SEND_LIMIT)
}

/// Whether another attempt could succeed. The scheduler retries whatever
/// the frontend doesn't blame on the request itself: not found, an invalid
/// argument and an execution already started are final, a timeout is not
/// (`translateError`, service/worker/scheduler/activities.go:278-290 and
/// `IsServiceTransientError`, common/util.go:302-321 @ v1.32.0).
fn retryable(error: &anyhow::Error) -> bool {
    // The workflow's home is on another node, where this process cannot
    // send. Fail at once instead of holding the schedule for up to an hour.
    // TODO: forward the request to the home's owner.
    if error.is::<NotShardOwner>() {
        return false;
    }
    // A refusal by the kernel is a verdict on the run or on the request.
    !error.is::<KernelRejected>() && !error.is::<ExecutionNotFound>()
}

/// Draw a request ID for something a schedule sends.
pub(super) fn new_request_id(identities: &dyn IdentitySource) -> RequestId {
    RequestId(identities.next_uuid().to_string())
}

/// The scheduler's identity is visible in workflow history
/// (service/worker/scheduler/workflow.go:1522,1575-1577,1647,1665 @ v1.32.0).
pub(super) fn schedule_request_context(
    now: OffsetDateTime,
    request_id: RequestId,
    schedule: &ScheduleEntry,
) -> RequestContext {
    RequestContext {
        request_id,
        caller_identity: Some(format!(
            "temporal-scheduler-{}-{}",
            schedule.namespace, schedule.schedule_id.0
        )),
        principal: None,
        received_at: now,
    }
}

impl ScheduleEntry {
    /// Record what became of a start and take it off the list, in one step.
    pub(super) fn finish_start(&mut self, start: &DecidedStart, outcome: StartOutcome) {
        if self
            .info
            .starting
            .front()
            .is_some_and(|first| first.request_id == start.request_id)
        {
            self.info.starting.pop_front();
        }
        // A refused start adds no action, even though a limited schedule
        // was charged for it when it was decided
        // (service/worker/scheduler/workflow.go:1413-1433 @ v1.32.0).
        let StartOutcome::Started { run, actual_time } = outcome else {
            return;
        };
        // AllowAll starts have results but never occupy the slot a
        // later Skip or BufferOne wake examines
        // (service/worker/scheduler/workflow.go:1432-1433,1462-1468 @ v1.32.0).
        if start.tracked {
            self.info.running_workflows.push(run.clone());
        }
        self.info.action_count += 1;
        self.info.recent_actions.push(ScheduleActionResult {
            schedule_time: start.action.schedule_time,
            actual_time,
            start_workflow_result: Some(run),
            start_workflow_status: WorkflowExecutionStatus::Running,
        });
        if self.info.recent_actions.len() > 10 {
            self.info.recent_actions.remove(0);
        }
    }
}

impl ScheduleStore {
    fn holds(&self, definition: &ScheduleEntry) -> bool {
        self.schedules
            .get(&(definition.namespace_id, definition.schedule_id.clone()))
            .is_some_and(|current| current.same_schedule(definition))
    }

    /// Send everything `definition`'s schedule has decided, recording each
    /// outcome as it arrives, and decide again while a start that wasn't
    /// made leaves the slot free for a buffered one. Return whether the
    /// schedule still exists.
    ///
    /// `again` says that the last decision itself left out such a start, and
    /// `sent` that an earlier executor may have sent some of the list.
    ///
    /// Changes received meanwhile wait in the schedule, so every attempt
    /// uses the definition, last result and last failure it was decided
    /// with.
    pub(super) async fn finish_decided<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        mut again: bool,
        mut sent: bool,
    ) -> bool {
        let key = (definition.namespace_id, definition.schedule_id.clone());
        loop {
            let (stop, start, targets) = {
                let Some(current) = self
                    .schedules
                    .get(&key)
                    .filter(|current| current.same_schedule(definition))
                else {
                    return false;
                };
                let stop = current.info.stopping.clone();
                let targets = match &stop {
                    Some(_) => current.info.running_workflows.clone(),
                    None => Vec::new(),
                };
                (stop, current.info.starting.front().cloned(), targets)
            };
            if let Some(stop) = stop {
                if !self.send_stop(runtime, definition, &stop, &targets).await {
                    return false;
                }
                // Neither outcome closes the run by itself. The start that
                // asked for this waits in the buffer until the watcher sees
                // the close, and a failed request is made again with the
                // next action (service/worker/scheduler/workflow.go:1656-1658,1674-1676 @ v1.32.0).
                let _ = self.amend(&key, |current| {
                    if current.same_schedule(definition) {
                        current.info.stopping = None;
                    }
                });
            } else if let Some(start) = start {
                tokio::task::consume_budget().await;
                let Some(outcome) = self.send_start(runtime, definition, &start, sent).await else {
                    return false;
                };
                again |= matches!(outcome, StartOutcome::Refused);
                let _ = self.amend(&key, |current| {
                    if current.same_schedule(definition) {
                        current.finish_start(&start, outcome);
                    }
                });
            } else if again {
                // A refusal can free the slot for a buffered start, never
                // for a time already skipped. Retry before taking new signals
                // (service/worker/scheduler/workflow.go:363-368,1413-1430,1459 @ v1.32.0).
                let Some(mut current) = self
                    .schedules
                    .get_mut(&key)
                    .filter(|current| current.same_schedule(definition))
                else {
                    return false;
                };
                if current.info.buffered_actions.is_empty() {
                    return true;
                }
                again = current.decide(runtime.identities().as_ref());
                sent = false;
            } else {
                return true;
            }
        }
    }

    /// Make one decided start, trying again until it succeeds, is refused or
    /// runs out of time. `None` means that the schedule was deleted.
    ///
    /// The deadline and the attempts count from here, after earlier starts
    /// and the namespace's permit, which is taken once however many attempts
    /// follow (service/worker/scheduler/workflow.go:1535-1545 @ v1.32.0).
    pub(super) async fn send_start<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        start: &DecidedStart,
        mut sent: bool,
    ) -> Option<StartOutcome> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let gate = self.start_gate.lock().expect("start gate").take();
            if let Some((started, release)) = gate {
                started.notify_one();
                release.notified().await;
            }
        }
        let clock = runtime.clock();
        let gone = &definition.info.search.executor.gone;
        gone.run_until_cancelled(self.acquire_start_permit(definition.namespace_id))
            .await?;
        // The frontend checks the priority of every start and the scheduler
        // passes it on unchecked, so an invalid one fails each start and
        // never a create or an update
        // (service/frontend/workflow_handler.go:678 and
        // service/worker/scheduler/workflow.go:1532 @ v1.32.0).
        if let Some(Err(reason)) = definition
            .action
            .start_workflow
            .priority
            .as_ref()
            .map(tokeira_kernel::Priority::validate)
        {
            log_refused(definition, start, &reason);
            return Some(StartOutcome::Refused);
        }
        let begun = clock.now();
        let mut attempts = Attempts::begin(begun, start_limit(definition, &start.action, begun));
        loop {
            if !self.holds(definition) {
                return None;
            }
            let attempt = self.attempt_start(runtime, definition, start, sent);
            let limit = attempts.limit(clock.now());
            let error = match tokio::time::timeout(limit, attempt).await {
                Ok(Ok(outcome)) => return outcome,
                Ok(Err(error)) => error,
                Err(elapsed) => elapsed.into(),
            };
            sent = true;
            let uncertain = retryable(&error);
            if uncertain && attempts.next(clock.as_ref(), gone).await {
                tracing::debug!(
                    %error,
                    schedule_id = %definition.schedule_id.0,
                    "retrying a scheduled start"
                );
                continue;
            }
            if !self.holds(definition) {
                return None;
            }
            // The last attempt may have committed without an answer. Look
            // once more before giving its slot to another start, or a Skip
            // schedule could run two workflows at a time. This differs from
            // v1.32.0 on purpose: it records such a start as failed, and
            // loses track of the run
            // (service/worker/scheduler/workflow.go:1419-1428,1536-1546 @ v1.32.0).
            if uncertain
                && let Ok(Ok(Some(run))) = tokio::time::timeout(
                    ATTEMPT_LIMIT.unsigned_abs(),
                    recorded_run(runtime, definition, start),
                )
                .await
            {
                return Some(StartOutcome::Started {
                    run,
                    actual_time: clock.now(),
                });
            }
            log_refused(definition, start, &error);
            return Some(StartOutcome::Refused);
        }
    }

    /// One attempt at a start. After an earlier attempt it first looks for
    /// the run that attempt may have made, whatever has become of the run
    /// since: a manual start may reuse a closed ID, so sending it again
    /// could make a second run.
    async fn attempt_start<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        start: &DecidedStart,
        sent: bool,
    ) -> anyhow::Result<Option<StartOutcome>> {
        let started = |run| StartOutcome::Started {
            run,
            actual_time: runtime.clock().now(),
        };
        if sent {
            if let Some(run) = recorded_run(runtime, definition, start).await? {
                return Ok(Some(started(run)));
            }
            if !self.holds(definition) {
                return Ok(None);
            }
        }
        let request = start_request(runtime, definition, start);
        let workflow_id = request.workflow_id.clone();
        let run = match runtime.start_workflow_with_policy(request).await {
            Ok(
                StartWorkflowResult::Started {
                    run_key, run_id, ..
                }
                | StartWorkflowResult::Deduped {
                    run_key, run_id, ..
                },
            ) => Some(WorkflowExecution {
                namespace_id: definition.namespace_id,
                workflow_id,
                run_id,
                run_key,
            }),
            // The run in the way may be our own: an attempt whose answer was
            // lost can commit after the lookup above, or continue as new
            // before the runtime looks.
            Ok(StartWorkflowResult::UsedExisting { .. } | StartWorkflowResult::Rejected { .. }) => {
                recorded_run(runtime, definition, start).await?
            }
            Err(error)
                if error
                    .downcast_ref::<KernelRejected>()
                    .is_some_and(|rejected| matches!(rejected.0, Reject::RunAlreadyExists)) =>
            {
                recorded_run(runtime, definition, start).await?
            }
            Err(error) => return Err(error),
        };
        Ok(Some(match run {
            Some(run) => started(run),
            None => {
                log_refused(definition, start, &"the workflow ID is already in use");
                StartOutcome::Refused
            }
        }))
    }

    /// Cancel or terminate each target, trying again until the request is
    /// accepted, is refused or runs out of time. Return whether the schedule
    /// still exists.
    ///
    /// An attempt that repeats a committed one is harmless. The kernel
    /// answers a second cancel, and a cancel of a closed run, without an
    /// event, and refuses to terminate a closed run.
    async fn send_stop<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        stop: &DecidedStop,
        targets: &[WorkflowExecution],
    ) -> bool {
        let clock = runtime.clock();
        let gone = &definition.info.search.executor.gone;
        for target in targets {
            let mut attempts = Attempts::begin(clock.now(), SEND_LIMIT);
            let mut repeated = false;
            loop {
                let now = clock.now();
                let request = schedule_request_context(now, stop.request_id.clone(), definition);
                let attempt = stop_workflow(runtime, target, stop.terminate, request);
                let error = match tokio::time::timeout(attempts.limit(now), attempt).await {
                    Ok(Ok(())) => break,
                    Ok(Err(error)) => error,
                    Err(elapsed) => elapsed.into(),
                };
                // The earlier attempt may have stopped the run without an
                // answer. This refusal then means that the run is closed,
                // replaced or removed, which is all the stop was for.
                let refused = error.is::<KernelRejected>() || error.is::<ExecutionNotFound>();
                if repeated && refused {
                    break;
                }
                repeated = true;
                let again = retryable(&error) && attempts.next(clock.as_ref(), gone).await;
                if !self.holds(definition) {
                    return false;
                }
                if !again {
                    tracing::warn!(
                        %error,
                        schedule_id = %definition.schedule_id.0,
                        workflow_id = %target.workflow_id.0,
                        terminate = stop.terminate,
                        "a schedule could not stop its running workflow"
                    );
                    break;
                }
            }
        }
        true
    }
}

fn log_refused(definition: &ScheduleEntry, start: &DecidedStart, error: &dyn std::fmt::Display) {
    tracing::warn!(
        %error,
        namespace = %definition.namespace,
        schedule_id = %definition.schedule_id.0,
        schedule_time = %start.action.schedule_time,
        "a scheduled workflow was not started"
    );
}

/// The run that an earlier attempt at `start` made, found by request ID even
/// after it has continued as new or closed.
async fn recorded_run<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    start: &DecidedStart,
) -> anyhow::Result<Option<WorkflowExecution>> {
    let execution = ExecutionRef {
        namespace_id: definition.namespace_id,
        workflow_id: schedule_workflow_id(
            &definition.action.start_workflow.workflow_id,
            start.action.nominal_time,
        ),
        run_id: None,
    };
    let record = runtime
        .repo()
        .lookup_request_dedupe(&execution, &start.request_id)
        .await?;
    Ok(record.map(|record| WorkflowExecution {
        namespace_id: record.namespace_id,
        workflow_id: record.workflow_id,
        run_id: record.run_id,
        run_key: record.run_key,
    }))
}

fn start_request<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    start: &DecidedStart,
) -> StartRequest {
    let action = &definition.action.start_workflow;
    let nominal_time = start.action.nominal_time;
    let namespace_id = definition.namespace_id;
    let workflow_id = schedule_workflow_id(&action.workflow_id, nominal_time);
    let run_id = start.run_id;
    // Only explicitly overlapping requests discard the chain result
    // (service/worker/scheduler/workflow.go:1499-1504 @ v1.32.0).
    let carry = start.action.overlap_policy_override != Some(OverlapPolicy::AllowAll);
    let (workflow_execution_timeout, workflow_run_timeout) =
        crate::timeout::resolve_workflow_start_timeouts(
            action.workflow_execution_timeout,
            action.workflow_run_timeout,
        );
    let now = runtime.clock().now();
    StartRequest {
        advice_policy: crate::runtime::continue_as_new_advice_policy(),
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: action.workflow_type.clone(),
        task_queue: action.task_queue.clone(),
        input: action.input.clone(),
        header: action.header.clone(),
        memo: action.memo.clone(),
        search_attributes: scheduled_workflow_search_attributes(
            &action.search_attributes,
            &definition.schedule_id,
            nominal_time,
        ),
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout: action
            .workflow_task_timeout
            .unwrap_or(Duration::seconds(10)),
        retry_policy: action
            .retry_policy
            .clone()
            .map(crate::retry::workflow_retry_policy_with_defaults),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: if start.action.manual {
            WorkflowIdReusePolicy::AllowDuplicate
        } else {
            WorkflowIdReusePolicy::RejectDuplicate
        },
        // A Schedule action starts a fresh execution (Initiator UNSPECIFIED).
        initiator: None,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: action.user_metadata.clone(),
        links: Vec::new(),
        on_conflict_options: None,
        priority: action.priority.clone(),
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: Some(run_id),
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: definition.continued_failure.clone().filter(|_| carry),
        last_completion_result: definition.last_completion_result.clone().filter(|_| carry),
        first_run_started_at: None,
        request: schedule_request_context(now, start.request_id.clone(), definition),
        now,
        client_cron_schedule: None,
        // The scheduler owns recurrence. A workflow cron here would
        // start a second chain (service/worker/scheduler/workflow.go:1513-1534 @ v1.32.0).
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

/// Ask one run's chain to stop, once.
///
/// The request names no run, so it reaches the chain's latest one, and is
/// fenced by the run the schedule started. Closure or ID reuse between
/// refresh and commit must neither release the buffer nor affect the
/// replacement chain (service/worker/scheduler/activities.go:233-275 @ v1.32.0).
async fn stop_workflow<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflow: &WorkflowExecution,
    terminate: bool,
    request: RequestContext,
) -> anyhow::Result<()> {
    let execution = ExecutionRef {
        namespace_id: workflow.namespace_id,
        workflow_id: workflow.workflow_id.clone(),
        run_id: None,
    };
    let first_execution_run_id = Some(workflow.run_id.0.to_string());
    let now = runtime.clock().now();
    let result = if terminate {
        let request = TerminateRequest {
            first_execution_run_id,
            reason: "terminated by schedule overlap policy".to_string(),
            details: None,
            identity: request.caller_identity.clone().unwrap_or_default(),
            links: Vec::new(),
            request,
            now,
        };
        runtime.terminate_workflow(execution, request).await?
    } else {
        let request = CancelRequest {
            first_execution_run_id,
            reason: "cancelled by schedule overlap policy".to_string(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            request,
            now,
        };
        runtime.cancel_workflow(execution, request).await?
    };
    match result {
        CommitResult::Applied { .. } | CommitResult::Duplicate => Ok(()),
        CommitResult::Conflict { reason } => Err(anyhow::anyhow!(reason)),
        CommitResult::CurrentExecutionConflict { .. } => {
            Err(anyhow::anyhow!("the current execution changed"))
        }
    }
}

/// Request cancellation of each workflow once, without retrying. A schedule
/// cancels through its executor, which retries.
pub async fn cancel_workflows<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    request: RequestContext,
) {
    stop_workflows(runtime, workflows, false, request).await;
}

/// Terminate each workflow once, without retrying. A schedule terminates
/// through its executor, which retries, and even then waits for its watcher
/// to observe the close before the next start
/// (service/worker/scheduler/workflow.go:1661-1677 @ v1.32.0).
pub async fn terminate_workflows<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    request: RequestContext,
) {
    stop_workflows(runtime, workflows, true, request).await;
}

async fn stop_workflows<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    terminate: bool,
    request: RequestContext,
) {
    for workflow in workflows {
        if let Err(error) = stop_workflow(runtime, workflow, terminate, request.clone()).await {
            tracing::warn!(
                %error,
                workflow_id = %workflow.workflow_id.0,
                terminate,
                "could not stop a scheduled workflow"
            );
        }
    }
}

/// Give each start and the stop their IDs, in the order they will be sent.
pub(super) fn claim_starts(
    overlapping: Vec<BufferedAction>,
    tracked: Option<BufferedAction>,
    identities: &dyn IdentitySource,
) -> VecDeque<DecidedStart> {
    let overlapping = overlapping.into_iter().map(|action| (action, false));
    overlapping
        .chain(tracked.map(|action| (action, true)))
        .map(|(action, tracked)| DecidedStart {
            action,
            request_id: new_request_id(identities),
            run_id: RunId(identities.next_uuid()),
            tracked,
        })
        .collect()
}
