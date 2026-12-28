//! Work a schedule has decided and not finished.
//!
//! A pass stores each start, and at most one cancel or terminate, in the
//! same write as the decision that chose it and before anything is sent. The
//! rest is split in two. [`ScheduleStore::send_start`] and
//! [`ScheduleStore::send_stop`] do all the waiting and change nothing in the
//! schedule. [`ScheduleEntry::finish_start`] folds one outcome into it.
//!
//! A pass that finds unfinished work sends it first, with the stored
//! IDs, before it takes a change, refreshes a run or decides anything else.
//! A node that stops part way therefore loses no start, makes no second
//! one, and charges no second action.
//!
//! A node sends only while its lease certainly holds
//! ([`HeldLease::may_send`]). An attempt takes at most half the time that is
//! then left, so it waits for none past the end of the lease, when another
//! node may send the same. What is still under way then, here or on the node
//! that owns the workflow's home ([`super::forward`]), has the same request
//! ID and the same run ID.

use std::{collections::VecDeque, time::Duration as StdDuration};

use anyhow::Context as _;
use thiserror::Error;
use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_kernel::{
    CancelRequest, Reject, StartRequest, TerminateRequest, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};
use tokeira_storage::{CommitResult, RunRepository};
use tokeira_types::{
    ExecutionRef, IdentitySource, RequestContext, RequestId, RunId, RunKey, WorkflowId,
};

use super::{
    BufferedAction, OverlapPolicy, ScheduleActionResult, ScheduleEntry, ScheduleStore,
    StartWorkflowAction, WorkflowExecution, WorkflowExecutionStatus, forward::Sent,
    schedule_workflow_id, scheduled_workflow_search_attributes,
};
use crate::{
    KernelRejected, StartWorkflowResult, TokeiraRuntime, record_lease::HeldLease,
    retry::scheduled_retry_policy,
};

/// The longest that one attempt at a start, cancel or terminate may take.
pub const SCHEDULE_ATTEMPT_LIMIT: StdDuration = ATTEMPT_LIMIT.unsigned_abs();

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

impl DecidedStart {
    /// The workflow ID that the start gives its run, and so where the run has
    /// its home.
    pub(super) fn workflow_id(&self, definition: &ScheduleEntry) -> Result<WorkflowId, Refused> {
        let base = &action_of(definition)?.workflow_id;
        Ok(schedule_workflow_id(base, self.action.nominal_time))
    }
}

/// What a decided start starts. A schedule without an action decides none
/// ([`ScheduleEntry::decide`]), so a missing one is no more than a refusal.
fn action_of(definition: &ScheduleEntry) -> Result<&StartWorkflowAction, Refused> {
    let action = definition.action.start_workflow.as_ref();
    action.ok_or_else(|| Refused("the schedule has no action".into()))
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

    /// Wait for the next attempt's turn. `false` means that there is none,
    /// because it would begin after the deadline. The SDK gives up before a
    /// wait that would pass the deadline, not after it
    /// (`getRetryBackoffWithNowTime`, internal/internal_task_handlers.go in
    /// go.temporal.io/sdk v1.44.0, which v1.32.0 builds against).
    async fn next(&mut self, clock: &dyn Clock) -> bool {
        if clock.now().saturating_add(self.wait) > self.deadline {
            return false;
        }
        let wait = self.wait.unsigned_abs();
        self.wait = self.wait.saturating_mul(2).min(LONGEST_WAIT);
        tokio::time::sleep(wait).await;
        true
    }

    /// Say why the attempt that begins now is another one. Only the first of
    /// them is worth a warning: a send can go on for an hour.
    fn log_repeat(&self, definition: &ScheduleEntry, error: &anyhow::Error) {
        let error = format!("{error:#}");
        let schedule_id = &definition.schedule_id.0;
        if self.wait == FIRST_WAIT.saturating_mul(2) {
            tracing::warn!(
                error,
                schedule_id,
                "a schedule's request to a workflow is repeated"
            );
        } else {
            tracing::debug!(
                error,
                schedule_id,
                "a schedule's request to a workflow is repeated"
            );
        }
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

/// A verdict on what was sent, by this node or by the one that owns the
/// workflow's home. No other attempt can change it.
#[derive(Debug, Error)]
#[error("{0}")]
pub(super) struct Refused(pub(super) String);

/// Whether another attempt could succeed. The scheduler retries whatever
/// the frontend doesn't blame on the request itself: not found, an invalid
/// argument and an execution already started are final, a timeout is not
/// (`translateError`, service/worker/scheduler/activities.go:278-290 and
/// `IsServiceTransientError`, common/util.go:302-321 @ v1.32.0). A home that
/// has no owner yet, or whose owner can't be reached, is like a timeout.
pub(super) fn retryable(error: &anyhow::Error) -> bool {
    // A refusal by the kernel is a verdict on the run or on the request, also
    // when there is no such run.
    !error.is::<Refused>() && !error.is::<KernelRejected>()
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
    /// Make one decided start, trying again until it succeeds, is refused or
    /// runs out of time. `None` means that this node has lost the schedule.
    ///
    /// The deadline and the attempts count from here, after earlier starts
    /// and the namespace's permit, which is taken once however many attempts
    /// follow (service/worker/scheduler/workflow.go:1535-1545 @ v1.32.0).
    pub(super) async fn send_start<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        lease: &HeldLease,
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
        self.acquire_start_permit(definition.namespace_id).await;
        if let Err(reason) = check_start(definition) {
            log_refused(definition, start, &reason);
            return Some(StartOutcome::Refused);
        }
        let begun = clock.now();
        let mut attempts = Attempts::begin(begun, start_limit(definition, &start.action, begun));
        loop {
            if !lease.wait_to_send().await {
                return None;
            }
            let limit = attempts.limit(clock.now());
            let attempt = self.attempt_start(runtime, definition, start, sent, limit);
            let error = match tokio::time::timeout(limit, attempt).await {
                Ok(Ok(Some(run))) => {
                    return Some(StartOutcome::Started {
                        run,
                        actual_time: clock.now(),
                    });
                }
                // Only a node without the lease can find that the store no longer
                // has a start that was stored before it was sent.
                Ok(Ok(None)) => return None,
                Ok(Err(error)) => error,
                Err(elapsed) => elapsed.into(),
            };
            sent = true;
            let uncertain = retryable(&error);
            if uncertain && attempts.next(clock.as_ref()).await {
                attempts.log_repeat(definition, &error);
                continue;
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

    /// Cancel or terminate each target, trying again until the request is
    /// accepted, is refused or runs out of time. `None` means that this node
    /// has lost the schedule.
    ///
    /// An attempt that repeats a committed one is harmless. The kernel
    /// answers a second cancel, and a cancel of a closed run, without an
    /// event, and refuses to terminate a closed run.
    pub(super) async fn send_stop<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        lease: &HeldLease,
        definition: &ScheduleEntry,
        stop: &DecidedStop,
        targets: &[WorkflowExecution],
    ) -> Option<()> {
        let clock = runtime.clock();
        for target in targets {
            let mut attempts = Attempts::begin(clock.now(), SEND_LIMIT);
            let mut repeated = false;
            loop {
                if !lease.wait_to_send().await {
                    return None;
                }
                let limit = attempts.limit(clock.now());
                let attempt = self.attempt_stop(runtime, definition, stop, target, limit);
                let error = match tokio::time::timeout(limit, attempt).await {
                    Ok(Ok(Some(()))) => break,
                    // As for a start.
                    Ok(Ok(None)) => return None,
                    Ok(Err(error)) => error,
                    Err(elapsed) => elapsed.into(),
                };
                // The earlier attempt may have stopped the run without an
                // answer. This refusal then means that the run is closed,
                // replaced or removed, which is all the stop was for.
                let refused = !retryable(&error);
                if repeated && refused {
                    break;
                }
                repeated = true;
                if !refused && attempts.next(clock.as_ref()).await {
                    attempts.log_repeat(definition, &error);
                    continue;
                }
                tracing::warn!(
                    error = format!("{error:#}"),
                    schedule_id = %definition.schedule_id.0,
                    workflow_id = %target.workflow_id.0,
                    terminate = stop.terminate,
                    "a schedule could not stop its running workflow"
                );
                break;
            }
        }
        Some(())
    }

    /// One attempt at a start, by the node that owns the workflow's home.
    /// `None` means that the store no longer has the start.
    ///
    /// After an earlier attempt it first looks for the run that attempt may
    /// have made, whatever has become of the run since. A second run is
    /// impossible either way, because the start's run ID was fixed with the
    /// decision and the kernel refuses one that exists. The lookup spares the
    /// owner a start that can create nothing.
    async fn attempt_start<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        start: &DecidedStart,
        sent: bool,
        limit: StdDuration,
    ) -> anyhow::Result<Option<WorkflowExecution>> {
        if sent && let Some(run) = recorded_run(runtime, definition, start).await? {
            return Ok(Some(run));
        }
        let workflow_id = start.workflow_id(definition)?;
        let request_id = &start.request_id;
        let sent = self.send_elsewhere(runtime, definition, request_id, &workflow_id, None, limit);
        match sent.await? {
            Sent::Here => start_here(runtime, definition, start).await.map(Some),
            Sent::Gone => Ok(None),
            Sent::Done(run_id) => {
                let run_id = run_id.context("the answer to a start names no run")?;
                Ok(Some(WorkflowExecution {
                    namespace_id: definition.namespace_id,
                    run_key: RunKey::derive(definition.namespace_id, &workflow_id, run_id),
                    workflow_id,
                    run_id,
                }))
            }
        }
    }

    /// One attempt at a stop, in the same way.
    async fn attempt_stop<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        stop: &DecidedStop,
        target: &WorkflowExecution,
        limit: StdDuration,
    ) -> anyhow::Result<Option<()>> {
        let (request_id, run) = (&stop.request_id, Some(target.run_id));
        let workflow_id = &target.workflow_id;
        let sent = self.send_elsewhere(runtime, definition, request_id, workflow_id, run, limit);
        match sent.await? {
            Sent::Here => stop_here(runtime, definition, stop, target).await.map(Some),
            Sent::Gone => Ok(None),
            Sent::Done(_) => Ok(Some(())),
        }
    }
}

/// Make a start whose workflow has its home on this node.
///
/// This is all that a start on behalf of another node has in common with one
/// of this node's own schedules, and so the two can't differ.
pub(super) async fn start_here<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    start: &DecidedStart,
) -> anyhow::Result<WorkflowExecution> {
    let request = start_request(runtime, definition, start)?;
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
    run.ok_or_else(|| Refused("the workflow ID is already in use".to_owned()).into())
}

/// Send a stop to a workflow whose home is on this node.
pub(super) async fn stop_here<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    stop: &DecidedStop,
    target: &WorkflowExecution,
) -> anyhow::Result<()> {
    let now = runtime.clock().now();
    let request = schedule_request_context(now, stop.request_id.clone(), definition);
    stop_workflow(runtime, target, stop.terminate, request).await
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
pub(super) async fn recorded_run<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    start: &DecidedStart,
) -> anyhow::Result<Option<WorkflowExecution>> {
    let execution = ExecutionRef {
        namespace_id: definition.namespace_id,
        workflow_id: start.workflow_id(definition)?,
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

/// What the frontend checks of a start and not of a create or an update. The scheduler passes
/// both on unchecked, so an invalid one fails each start, before anything is sent
/// (service/frontend/workflow_handler.go:625,678 and
/// service/worker/scheduler/workflow.go:1514-1533 @ v1.32.0).
fn check_start(definition: &ScheduleEntry) -> Result<(), Refused> {
    let action = action_of(definition)?;
    if let Some(policy) = &action.retry_policy {
        scheduled_retry_policy(policy.clone()).map_err(Refused)?;
    }
    if let Some(priority) = &action.priority {
        let valid = priority.validate();
        valid.map_err(|reason| Refused(reason.into()))?;
    }
    Ok(())
}

fn start_request<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    definition: &ScheduleEntry,
    start: &DecidedStart,
) -> Result<StartRequest, Refused> {
    let action = action_of(definition)?;
    let nominal_time = start.action.nominal_time;
    let namespace_id = definition.namespace_id;
    let workflow_id = start.workflow_id(definition)?;
    let run_id = start.run_id;
    // Only explicitly overlapping requests discard the chain result
    // (service/worker/scheduler/workflow.go:1499-1504 @ v1.32.0).
    let carry = start.action.overlap_policy_override != Some(OverlapPolicy::AllowAll);
    let (workflow_execution_timeout, workflow_run_timeout) =
        crate::timeout::resolve_workflow_start_timeouts(
            action.workflow_execution_timeout,
            action.workflow_run_timeout,
        );
    let retry_policy = action
        .retry_policy
        .clone()
        .map(scheduled_retry_policy)
        .transpose()
        .map_err(Refused)?;
    let now = runtime.clock().now();
    Ok(StartRequest {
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
        retry_policy,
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
        // The action's own override stays behind, so its run is routed as if there were none
        // (service/worker/scheduler/workflow.go:1514-1533 @ v1.32.0).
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
    })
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
/// cancels through its pass, which retries.
pub async fn cancel_workflows<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    request: RequestContext,
) {
    stop_workflows(runtime, workflows, false, request).await;
}

/// Terminate each workflow once, without retrying. A schedule terminates
/// through its pass, which retries, and even then waits for its watcher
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
