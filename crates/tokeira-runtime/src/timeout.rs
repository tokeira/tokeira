//! Workflow-level timeout tracking and scanning.
//!
//! Owns the in-memory set of open workflow runs that carry an execution- or
//! run-level timeout, evaluates whether either deadline has passed, and drives a
//! background scanner that submits the corresponding timeout command to the
//! owning lane.
//!
//! The tracking state here is *volatile and derived*. The durable transition log
//! is authoritative for whether a run is open and what its timeouts are; this map
//! exists only so the scanner does not have to re-read the store for every run on
//! every tick. It is reconstructed from durable history by
//! `crate::recovery::sweep_shard` whenever this node takes over a shard, so
//! losing it to a crash or failover costs a rebuild, never correctness. Entries
//! are tagged with their `ShardId` so a handoff can drop exactly the runs this
//! node no longer owns via [`WorkflowTimeoutTrackingState::remove_all_for_shard`]
//! without disturbing co-resident shards.
//!
//! Unrepresentable deadlines saturate at the latest date. Admission caps new
//! client durations, but recovered history can still contain earlier uncapped
//! values; those must never panic or wrap into a different deadline.

use tokeira_kernel::{deadline_after, initial_execution_expiration};

use std::sync::{Arc, RwLock};

use anyhow::Result;
use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_kernel::{Command, RetryState, WorkflowExecutionTimedOutRequest, WorkflowTimeoutType};
use tokeira_types::{RunKey, ShardId};
use tokio_util::sync::CancellationToken;

use crate::successor::{SuccessorCause, SuccessorPlan, SuccessorTiming, load_started_event_inputs};

use crate::{
    lane::LaneHandle,
    metrics as runtime_metrics,
    runtime::workflow_task::{workflow_retry, workflow_run_timeout_failure},
    scanner::pick_lane_for_run_key,
    shard::ShardOwner,
};

/// Preserve each validated start field unless a positive execution limit
/// supplies or shortens the run. A zero is observable in history, even though
/// it creates no deadline (service/history/api/create_workflow_util.go:333-344,363-374
/// and service/history/historybuilder/event_factory.go:55-57 @ v1.32.0).
/// Both schedule drivers resolve the copied action at each firing
/// (service/worker/scheduler/workflow.go:1513-1521 @ v1.32.0).
pub fn resolve_workflow_start_timeouts(
    execution: Option<Duration>,
    run: Option<Duration>,
) -> (Option<Duration>, Option<Duration>) {
    let resolved = match (execution, run) {
        (Some(limit), Some(value)) if limit.is_positive() && value.is_positive() => {
            Some(limit.min(value))
        }
        (Some(limit), _) if limit.is_positive() => Some(limit),
        _ => run,
    };
    (execution, resolved)
}

/// Runtime-local timeout tracking entry for one open run.
///
/// Captures only the fields the scanner needs to decide a timeout without
/// reloading the run from the store. A copy of the authoritative timeouts, not a
/// source of truth: it is rebuilt from durable state on shard takeover.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTimeoutEntry {
    pub run_key: RunKey,
    /// Shard that owns this run, so a handoff can evict exactly the entries this
    /// node no longer owns.
    pub shard_id: ShardId,
    /// A committed start may inherit a reset clock with sub-millisecond
    /// precision. Recovery from state alone has only the chain anchor.
    pub recorded_execution_expiration: Option<OffsetDateTime>,
    pub workflow_execution_timeout: Option<Duration>,
    pub workflow_run_timeout: Option<Duration>,
    /// When the *current* run's `WorkflowExecutionStarted` event was written.
    pub started_at: OffsetDateTime,
    /// First-workflow-task backoff (cron/delayed/retry start). The run timeout is
    /// anchored on the run's EXECUTION time — `started_at + workflow_start_delay` —
    /// because in v1.32.0 the run does not begin executing until the backoff elapses
    /// (there the started event is itself written at that later time).
    pub workflow_start_delay: Option<Duration>,
    /// Start of the *first* run in the execution chain (continue-as-new / retry),
    /// the anchor for the execution timeout. `None` for an original run, where the
    /// execution clock coincides with `started_at`.
    pub first_run_started_at: Option<OffsetDateTime>,
    /// Whether the run has a retry policy. The timeout itself reads the policy from the
    /// run, since what follows also depends on the attempt and the policy's settings.
    pub has_retry_policy: bool,
}

/// Shared in-memory tracking state for workflow timeouts.
///
/// Cloning shares the underlying map (it is `Arc`-backed), so the scanner, the
/// lanes that insert/remove entries, and shard recovery all observe one set.
#[derive(Clone, Debug)]
pub struct WorkflowTimeoutTrackingState {
    pub(crate) wake: crate::deadline_wake::DeadlineWake,
    pub(crate) inner: crate::acquisition_tracking::AcquisitionEntries<RunKey, WorkflowTimeoutEntry>,
}

impl Default for WorkflowTimeoutTrackingState {
    fn default() -> Self {
        let wake = crate::deadline_wake::DeadlineWake::default();
        Self {
            inner: crate::acquisition_tracking::AcquisitionEntries::with_deadlines(
                wake.clone(),
                workflow_timeout_due_at,
            ),
            wake,
        }
    }
}

impl WorkflowTimeoutTrackingState {
    pub(crate) fn set_owner(&self, owner: Arc<RwLock<ShardOwner>>) {
        self.inner.set_owner(owner);
    }
    pub(crate) fn for_acquisition(&self, acquisition: crate::shard::ShardAcquisition) -> Self {
        Self {
            inner: self.inner.for_acquisition(acquisition),
            ..self.clone()
        }
    }
    /// Install only for the current acquisition; recovery may install before activation.
    pub fn insert(&self, entry: WorkflowTimeoutEntry) {
        self.inner.insert(entry.run_key, entry.shard_id, entry);
    }
    /// Stop tracking after the authoritative transition has resolved this key.
    pub fn remove(&self, run_key: RunKey) {
        self.inner.remove(&run_key);
    }
    /// Purge the departing home under the ownership lock, before a replacement can install.
    pub fn remove_all_for_shard(&self, shard_id: ShardId) {
        self.inner.retain(|_, entry| entry.shard_id != shard_id);
    }
    /// Snapshot values for inspection; scanners additionally validate acquisition and revision.
    pub fn snapshot(&self) -> Vec<WorkflowTimeoutEntry> {
        self.inner
            .snapshot(None)
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
    /// Snapshot only this execution home's values.
    pub fn snapshot_for_shard(&self, shard_id: ShardId) -> Vec<WorkflowTimeoutEntry> {
        self.inner
            .snapshot(Some(shard_id))
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
}

/// Tuning for the workflow timeout scanner loop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowTimeoutScannerConfig {
    /// Maximum delay between scans; approaching tracked deadlines shorten it.
    pub scan_interval: tokio::time::Duration,
    /// Upper bound on timeouts submitted per scan, so a large backlog of expired
    /// runs cannot monopolize a tick; the remainder is picked up on the next pass.
    pub max_timeouts_per_scan: usize,
}

impl Default for WorkflowTimeoutScannerConfig {
    fn default() -> Self {
        Self {
            scan_interval: tokio::time::Duration::from_secs(1),
            max_timeouts_per_scan: 100,
        }
    }
}

/// Which workflow-level deadline a run has exceeded.
#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowTimeoutViolation {
    /// Execution timeout: measured from the first run in the execution chain.
    ExecutionTimeout,
    /// Run timeout: measured from the start of the current run.
    RunTimeout,
}

impl WorkflowTimeoutEntry {
    fn execution_deadline(&self) -> Option<OffsetDateTime> {
        let timeout = self
            .workflow_execution_timeout
            .filter(|t| t.is_positive())?;
        self.recorded_execution_expiration
            .or_else(|| match self.first_run_started_at {
                None => initial_execution_expiration(self.started_at, Some(timeout)),
                // On recovery a successor's anchor cannot distinguish a reset
                // clock from an ordinary first start. Retain the exact anchor
                // without reading history on each scan. Reset clocks must not
                // be rounded (service/history/workflow/mutable_state_impl.go:9085-9097 @ v1.32.0).
                Some(anchor) => Some(deadline_after(anchor, timeout)),
            })
    }

    fn run_deadline(&self) -> Option<OffsetDateTime> {
        let limit = self.workflow_run_timeout.filter(|t| t.is_positive())?;
        let start = deadline_after(
            self.started_at,
            self.workflow_start_delay.unwrap_or_default(),
        );
        Some(deadline_after(start, limit))
    }
}

/// Execution expiration bounds the entire chain and wins when both limits
/// have elapsed. A stored zero means unlimited, including after takeover
/// (common/util.go:585-588 and service/history/workflow/mutable_state_impl.go:3070-3084 @ v1.32.0).
pub fn evaluate_workflow_timeout(
    entry: &WorkflowTimeoutEntry,
    now: OffsetDateTime,
) -> Option<WorkflowTimeoutViolation> {
    if entry
        .execution_deadline()
        .is_some_and(|deadline| now > deadline)
    {
        return Some(WorkflowTimeoutViolation::ExecutionTimeout);
    }
    if entry.run_deadline().is_some_and(|deadline| now > deadline) {
        return Some(WorkflowTimeoutViolation::RunTimeout);
    }
    None
}

/// Whether the chain can still go on after a run timeout that is handled at `now`.
///
/// Temporal's timer for a run fires on the first whole millisecond after its deadline.
/// The chain's deadline is rounded to a millisecond, so a run that has all of the chain's
/// time always finds it reached, and closes as timed out without asking its retry policy.
/// This scanner can wake within that millisecond, and must give the same answer then
/// (service/history/shard/task_key_generator.go:76-78,
/// service/history/timer_queue_active_task_executor.go:685-701 and common/util.go:585-588
/// @ v1.32.0).
pub fn chain_goes_on(deadline: Option<OffsetDateTime>, now: OffsetDateTime) -> bool {
    deadline.is_none_or(|deadline| deadline - now > Duration::MILLISECOND)
}

/// Evaluate the tracked set once and submit a timeout command for each expired
/// run, capped at `max_timeouts_per_scan`. Generic over the submit closure so the
/// same pass can be unit-tested without a live lane. An expired entry is removed
/// only after the submit resolves, so a submit failure leaves it to be retried.
pub(crate) async fn scan_workflow_timeouts_once<F, Fut>(
    tracking: &WorkflowTimeoutTrackingState,
    shard_id: Option<ShardId>,
    config: &WorkflowTimeoutScannerConfig,
    now: OffsetDateTime,
    mut submit_timeout: F,
) where
    F: FnMut(WorkflowTimeoutEntry, WorkflowTimeoutViolation, OffsetDateTime) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut entries = tracking.inner.select_active(shard_id, |entry| {
        entry.deadline_pending
            && workflow_timeout_due_at(&entry.value).is_some_and(|due| due <= now)
    });
    entries.sort_by_key(|entry| (workflow_timeout_due_at(&entry.value), entry.value.run_key));
    let mut submitted = 0usize;

    for tracked in entries {
        if !tracking.inner.active(&tracked) {
            continue;
        }
        let entry = tracked.value.clone();
        if submitted >= config.max_timeouts_per_scan {
            break;
        }
        let Some(violation) = evaluate_workflow_timeout(&entry, now) else {
            continue;
        };

        if !tracking.inner.mark_attempted(&entry.run_key, &tracked) {
            continue;
        }
        match submit_timeout(entry.clone(), violation, now).await {
            Ok(()) => tracking.inner.remove_submitted(&entry.run_key, &tracked),
            Err(error) => {
                let message = error.to_string();
                // A kernel rejection means the run already advanced past the state
                // this timeout was computed against (e.g. it closed concurrently),
                // so the entry is stale: drop it rather than retry a command that
                // will keep being rejected. Other errors are transient (storage,
                // lane backpressure), so the entry is kept for the next scan.
                if message.contains("kernel rejected") {
                    tracing::debug!(
                        ?error,
                        run_key = ?entry.run_key,
                        "workflow timeout scanner timeout rejected by kernel"
                    );
                    tracking.inner.remove_submitted(&entry.run_key, &tracked);
                } else {
                    tracing::warn!(
                        ?error,
                        run_key = ?entry.run_key,
                        "workflow timeout scanner failed to submit timeout"
                    );
                }
            }
        }
        submitted += 1;
    }
}

// A periodic wake can cross the next cron boundary even when a run's timeout
// precedes it. Wake for known deadlines instead of backdating the successor to
// hide that lag. Temporal schedules WorkflowRunTimeoutTask at the expiration
// time (service/history/workflow/task_generator.go @ v1.32.0).
fn workflow_timeout_scan_delay(
    tracking: &WorkflowTimeoutTrackingState,
    now: OffsetDateTime,
    maximum: tokio::time::Duration,
) -> tokio::time::Duration {
    let revision = tracking.wake.begin_plan();
    let delay = tracking.inner.deadline_delay(now, maximum);
    tracking.wake.plan(now, revision, delay)
}

// Wake at the first instant the strict comparison can succeed. There
// is no such instant after a deadline saturated at the maximum date.
fn workflow_timeout_due_at(entry: &WorkflowTimeoutEntry) -> Option<OffsetDateTime> {
    [entry.execution_deadline(), entry.run_deadline()]
        .into_iter()
        .flatten()
        .min()?
        .checked_add(Duration::NANOSECOND)
}

/// Background loop: evaluate timeouts at approaching tracked deadlines, with
/// `scan_interval` bounding discovery of new runs and retries of failed submissions.
///
/// The active-shard set is re-read each tick (rather than captured once) so the
/// loop tracks ownership changes: a shard handed away stops being scanned and a
/// freshly swept shard starts, without restarting the task. Routing by `run_key`
/// keeps every command for a run on a single lane, preserving per-run command
/// serialization.
pub(crate) async fn run_workflow_timeout_scanner<R: tokeira_storage::RunRepository + 'static>(
    repo: Arc<R>,
    tracking: WorkflowTimeoutTrackingState,
    lanes: Vec<LaneHandle>,
    lane_count: usize,
    shard_owner: Arc<RwLock<ShardOwner>>,
    config: WorkflowTimeoutScannerConfig,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
) {
    let mut pass = WorkflowTimeoutPass::new(config.scan_interval, clock.now());
    loop {
        let now = clock.now();
        let delay = workflow_timeout_scan_delay(&tracking, now, pass.full.remaining(now));
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {},
            _ = tracking.wake.notify.notified() => {}
        }
        pass.run_once(
            &repo,
            &tracking,
            &lanes,
            lane_count,
            &shard_owner,
            &config,
            clock.as_ref(),
        )
        .await;
    }
}

/// Carries full-scan progression between bounded deadline wakes.
pub(crate) struct WorkflowTimeoutPass {
    full: crate::deadline_wake::FullPass,
}

impl WorkflowTimeoutPass {
    /// Anchor fallback reconciliation once; early deadline wakes do not reset it.
    pub(crate) fn new(period: std::time::Duration, now: OffsetDateTime) -> Self {
        Self {
            full: crate::deadline_wake::FullPass::new(period, now),
        }
    }

    /// Reconcile active shards and await timeout submissions before the next pass.
    pub(crate) async fn run_once<R: tokeira_storage::RunRepository + 'static>(
        &mut self,
        repo: &Arc<R>,
        tracking: &WorkflowTimeoutTrackingState,
        lanes: &[LaneHandle],
        lane_count: usize,
        shard_owner: &Arc<RwLock<ShardOwner>>,
        config: &WorkflowTimeoutScannerConfig,
        clock: &dyn Clock,
    ) {
        let now = clock.now();
        tracking.wake.start_scan(now);
        if self.full.start(now) {
            tracking.inner.begin_full_pass(false);
        }

        let active_shards: Vec<_> = shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .active_shards()
            .collect();
        for shard_id in active_shards {
            runtime_metrics::record_scanner_tick("workflow_timeout", shard_id.0);
            scan_workflow_timeouts_once(
                tracking,
                Some(shard_id),
                config,
                clock.now(),
                |entry, violation, now| {
                    runtime_metrics::record_scanner_dispatched("workflow_timeout", shard_id.0);
                    submit_workflow_timeout(
                        repo.clone(),
                        lanes.to_vec(),
                        lane_count,
                        entry,
                        violation,
                        now,
                    )
                },
            )
            .await;
        }
    }
}

/// Commit an expired run and start its retry or cron successor, if any.
///
/// The scan supplies one clock instant for the timeout decision and close; the
/// successor's applied Start installs its own tracking before this returns.
pub(crate) async fn submit_workflow_timeout<R: tokeira_storage::RunRepository + 'static>(
    repo: Arc<R>,
    lanes: Vec<LaneHandle>,
    lane_count: usize,
    entry: WorkflowTimeoutEntry,
    violation: WorkflowTimeoutViolation,
    now: OffsetDateTime,
) -> Result<()> {
    let lane = pick_lane_for_run_key(&lanes, lane_count, entry.run_key).clone();
    // At the chain's deadline nothing follows, and the close says so whether or not the
    // run has a retry policy (service/history/timer_queue_active_task_executor.go:687-701,834
    // @ v1.32.0).
    let mut retry_state = RetryState::Timeout;
    let mut new_execution_run_id = None;
    let mut successor_plan = None;
    // Execution expiration ends the entire chain. For a run timeout, every
    // metadata read is fallible: failure leaves the tracker eligible for a later
    // scan rather than committing a terminal close from incomplete inputs.
    if matches!(violation, WorkflowTimeoutViolation::RunTimeout)
        && let tokeira_kernel::LoadedRun::Existing(state) = repo.load_run(entry.run_key).await?
    {
        let started = Box::new(load_started_event_inputs(&*repo, entry.run_key).await?);
        if chain_goes_on(state.execution_expiration(started.recorded_expiration), now) {
            match workflow_retry(
                &state,
                &workflow_run_timeout_failure(),
                started.recorded_expiration,
                now,
            ) {
                Ok(backoff) => {
                    retry_state = RetryState::InProgress;
                    new_execution_run_id = Some(tokeira_types::RunId(lane.identities.next_uuid()));
                    successor_plan = Some(SuccessorPlan::Retry {
                        started,
                        timing: SuccessorTiming { now, backoff },
                        cause: SuccessorCause::RunTimeout,
                    });
                }
                Err(declined) => {
                    // The event keeps why there is no retry, also when a cron run follows.
                    retry_state = declined;
                    // Execution time includes the first task's delay. Anchoring
                    // there keeps @every in phase even when timeout processing is
                    // late. Only a real next time gives the timeout a successor ID
                    // (service/history/workflow/mutable_state_impl.go:1786-1794,3061-3063
                    // and service/history/timer_queue_active_task_executor.go:690-719 @ v1.32.0).
                    let scheduled_time = deadline_after(
                        state.started_at,
                        state.workflow_start_delay.unwrap_or(Duration::ZERO),
                    );
                    let next = started
                        .cron_schedule
                        .as_deref()
                        .filter(|schedule| !schedule.is_empty())
                        .and_then(|schedule| {
                            crate::schedule::cron_backoff_for_next_schedule(
                                schedule,
                                scheduled_time,
                                now,
                            )
                        });
                    if let Some(backoff) = next {
                        new_execution_run_id =
                            Some(tokeira_types::RunId(lane.identities.next_uuid()));
                        successor_plan = Some(SuccessorPlan::Cron {
                            started,
                            timing: SuccessorTiming { now, backoff },
                            cause: SuccessorCause::RunTimeout,
                        });
                    }
                }
            }
        }
    }
    lane.submit_with_successor(
        entry.run_key,
        Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
            timeout_type: match violation {
                WorkflowTimeoutViolation::ExecutionTimeout => WorkflowTimeoutType::ExecutionTimeout,
                WorkflowTimeoutViolation::RunTimeout => WorkflowTimeoutType::RunTimeout,
            },
            retry_state,
            new_execution_run_id,
            now,
        }),
        successor_plan,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod successor_scan_tests {
    use super::*;

    fn entry(started_at: OffsetDateTime) -> WorkflowTimeoutEntry {
        WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: None,
            workflow_run_timeout: Some(Duration::seconds(5)),
            started_at,
            workflow_start_delay: Some(Duration::seconds(3)),
            first_run_started_at: None,
            has_retry_policy: false,
        }
    }

    proptest::proptest! {
        // Stored durations, including pre-admission values, never overflow either scanner path.
        #[test]
        fn stored_workflow_deadlines_are_total(
            seconds in proptest::prelude::any::<i64>(),
            nanos in -999_999_999i32..=999_999_999,
            anchor in -377705116800i64..=253402300799,
        ) {
            let now = OffsetDateTime::from_unix_timestamp(anchor).unwrap();
            let duration = Duration::seconds(seconds)
                .saturating_add(Duration::nanoseconds(i64::from(nanos)));
            let mut entry = entry(now);
            entry.workflow_execution_timeout = Some(duration);
            entry.workflow_run_timeout = Some(duration);
            entry.workflow_start_delay = Some(duration);
            let _ = evaluate_workflow_timeout(&entry, now);
            let tracking = WorkflowTimeoutTrackingState::default();
            tracking.insert(entry);
            let maximum = tokio::time::Duration::from_secs(1);
            proptest::prop_assert!(workflow_timeout_scan_delay(&tracking, now, maximum) <= maximum);
        }
    }

    #[test]
    fn stored_zero_limits_never_wake_the_scanner() {
        let start = OffsetDateTime::UNIX_EPOCH;
        let mut entry = entry(start);
        entry.workflow_execution_timeout = Some(Duration::ZERO);
        entry.workflow_run_timeout = Some(Duration::ZERO);
        assert_eq!(workflow_timeout_due_at(&entry), None);
        assert_eq!(
            evaluate_workflow_timeout(&entry, start + Duration::DAY),
            None
        );
        entry.workflow_run_timeout = Some(Duration::SECOND);
        assert_eq!(
            workflow_timeout_due_at(&entry),
            Some(start + Duration::seconds(4) + Duration::NANOSECOND)
        );
        assert_eq!(
            evaluate_workflow_timeout(&entry, start + Duration::DAY),
            Some(WorkflowTimeoutViolation::RunTimeout)
        );
    }

    #[test]
    fn scanner_uses_the_rounded_execution_deadline() {
        let start = OffsetDateTime::UNIX_EPOCH + Duration::microseconds(500);
        let mut entry = entry(start);
        entry.workflow_execution_timeout = Some(Duration::SECOND);
        let deadline = OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(1001);
        assert_eq!(
            workflow_timeout_due_at(&entry),
            Some(deadline + Duration::NANOSECOND)
        );
        assert_eq!(evaluate_workflow_timeout(&entry, deadline), None);
        assert_eq!(
            evaluate_workflow_timeout(&entry, deadline + Duration::NANOSECOND),
            Some(WorkflowTimeoutViolation::ExecutionTimeout)
        );
    }

    #[test]
    fn stored_long_timeout_keeps_scan_bounded() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut entry = entry(now);
        entry.workflow_execution_timeout = Some(Duration::days(365 * 10_000));
        entry.workflow_run_timeout = Some(Duration::MAX);
        entry.workflow_start_delay = Some(Duration::MAX);
        assert_eq!(evaluate_workflow_timeout(&entry, now), None);
        let tracking = WorkflowTimeoutTrackingState::default();
        tracking.insert(entry);
        let maximum = tokio::time::Duration::from_secs(1);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, maximum),
            maximum
        );
    }

    #[test]
    fn successor_scan_wakes_before_cron_boundary() {
        let start = OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(20100);
        let tracking = WorkflowTimeoutTrackingState::default();
        let entry = entry(start);
        tracking.insert(entry.clone());
        let now = start + Duration::milliseconds(7800);
        let wake = now
            + Duration::try_from(workflow_timeout_scan_delay(
                &tracking,
                now,
                tokio::time::Duration::from_secs(1),
            ))
            .unwrap();
        assert_eq!(
            evaluate_workflow_timeout(&entry, wake),
            Some(WorkflowTimeoutViolation::RunTimeout)
        );
        let execution_time = start + Duration::seconds(3);
        let backoff =
            crate::schedule::cron_backoff_for_next_schedule("@every 3s", execution_time, wake)
                .unwrap();
        // A five-second timeout resumes the three-second schedule after six
        // seconds; a full polling interval here would add 800 ms of drift.
        assert!(wake + backoff - execution_time < Duration::milliseconds(6010));
    }

    #[test]
    fn successor_scan_bounds_idle_and_failed_retries() {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
        let tracking = WorkflowTimeoutTrackingState::default();
        let interval = tokio::time::Duration::from_secs(1);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, interval),
            interval
        );
        tracking.insert(entry(now - Duration::seconds(10)));
        let tracked = tracking.inner.snapshot(None).pop().unwrap();
        tracking
            .inner
            .mark_attempted(&tracked.value.run_key, &tracked);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, interval),
            interval
        );
        let mut future = entry(now);
        future.first_run_started_at = Some(now - Duration::seconds(5));
        future.workflow_execution_timeout = Some(Duration::milliseconds(5250));
        tracking.insert(future);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, interval),
            tokio::time::Duration::from_millis(250) + tokio::time::Duration::from_nanos(1)
        );
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;
    use std::{future::Future, task::Poll};

    fn entry(now: OffsetDateTime, seconds: i64) -> WorkflowTimeoutEntry {
        WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: None,
            workflow_run_timeout: Some(Duration::seconds(seconds)),
            started_at: now,
            workflow_start_delay: None,
            first_run_started_at: None,
            has_retry_policy: false,
        }
    }

    #[tokio::test]
    async fn workflow_notification_only_moves_earlier() {
        let now = OffsetDateTime::UNIX_EPOCH;
        for earlier in [false, true] {
            let tracking = WorkflowTimeoutTrackingState::default();
            workflow_timeout_scan_delay(&tracking, now, std::time::Duration::from_secs(10));
            tracking.insert(entry(now, if earlier { 2 } else { 20 }));
            let notified = tracking.wake.notify.notified();
            tokio::pin!(notified);
            let ready =
                std::future::poll_fn(|cx| Poll::Ready(notified.as_mut().poll(cx).is_ready())).await;
            assert_eq!(ready, earlier);
        }
    }

    #[tokio::test]
    async fn workflow_deadline_order_cap_and_failed_attempt_spacing() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let tracking = WorkflowTimeoutTrackingState::default();
        let early = entry(now, 1);
        let late = entry(now, 2);
        tracking.insert(late.clone());
        tracking.insert(early.clone());
        let now = now + Duration::seconds(5);
        let config = WorkflowTimeoutScannerConfig {
            max_timeouts_per_scan: 1,
            ..Default::default()
        };
        let mut seen = vec![];
        scan_workflow_timeouts_once(&tracking, None, &config, now, |entry, _, _| {
            seen.push(entry.run_key);
            async { anyhow::bail!("injected submission failure") }
        })
        .await;
        assert_eq!(seen, [early.run_key]);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, config.scan_interval),
            std::time::Duration::ZERO
        );
        scan_workflow_timeouts_once(&tracking, None, &config, now, |entry, _, _| {
            seen.push(entry.run_key);
            async { Ok(()) }
        })
        .await;
        assert_eq!(seen, [early.run_key, late.run_key]);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, config.scan_interval),
            config.scan_interval
        );
        tracking.inner.begin_full_pass(false);
        assert_eq!(
            workflow_timeout_scan_delay(&tracking, now, config.scan_interval),
            std::time::Duration::ZERO
        );
    }

    // A lane refusal is transient: the timeout stays tracked and is delivered
    // on a later pass, once the run has room.
    #[tokio::test]
    async fn a_refused_workflow_timeout_is_delivered_on_a_later_pass() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let tracking = WorkflowTimeoutTrackingState::default();
        let expired = entry(now, 1);
        tracking.insert(expired.clone());
        let now = now + Duration::seconds(5);
        let config = WorkflowTimeoutScannerConfig::default();
        let refusals: [fn() -> anyhow::Error; 2] = [
            || crate::WorkflowBusy.into(),
            || crate::LaneOverloaded.into(),
        ];
        let mut attempts = 0;
        for refusal in refusals {
            scan_workflow_timeouts_once(&tracking, None, &config, now, |_, _, _| {
                attempts += 1;
                async move { Err(refusal()) }
            })
            .await;
            tracking.inner.begin_full_pass(false);
        }
        assert_eq!(attempts, 2);
        let mut delivered = Vec::new();
        scan_workflow_timeouts_once(&tracking, None, &config, now, |entry, _, _| {
            delivered.push(entry.run_key);
            async { Ok(()) }
        })
        .await;
        assert_eq!(delivered, [expired.run_key]);
    }
}
