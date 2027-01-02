//! Shard recovery: one-time volatile-state sweep and lease renewal.
//!
//! When this node takes ownership of a shard it must rebuild the *derived*
//! delivery and timeout state that lives only in memory — republished workflow
//! and activity tasks, due timers, and the workflow/WFT/activity/Nexus timeout
//! tracking sets — from the durable transition log, which is the sole authority.
//! `sweep_shard_inner` performs that rebuild; [`run_lease_renewer`] keeps the shard's
//! durable lease alive for as long as this node owns it.
//!
//! Crash-safety and idempotency. Recovery reconstructs volatile indexes from
//! authoritative state. One-run repair transactions replace derived rows; both
//! walks finish behind the local writer barrier before activation. Due timer
//! firing and activity preparation then belong to Active-only scanners.
//! Duplicate delivery remains harmless
//! because the start transition checks the task incarnation.
//!
//! Ordering. The sweep must complete before the shard is marked `Active` and
//! starts admitting commands (see the `runtime::membership` client); admitting work
//! against half-reconstructed in-memory state would dispatch against an incomplete
//! view. The lease renewer is spawned alongside the sweep and signals loss through
//! its `on_lost` channel, so a shard whose lease is fenced mid-sweep can be torn
//! down rather than activated.
//!
//! Acquisition lifetime. Membership cancels a superseded or failed sweep and
//! only activates the same local acquisition that began it. Workflow-task
//! deadline installation and every other recovery tracker check that acquisition
//! under the owner lock, so an old sweep cannot overwrite successor tracking. These local checks do
//! not establish a durable fence: every repair transaction separately validates
//! the original acquisition's owner and epoch, including across OCC retries.

use std::{num::NonZeroUsize, sync::Arc};

use anyhow::{Context, Result, anyhow};
#[cfg(test)]
use time::OffsetDateTime;
use tokeira_storage::{
    LeaseOutcome, LeaseRepository, RecoveryCursor, RunRepository, WriteFence,
    answer::{Unanswered, answer_unless, answer_within},
    codec::skip_unreadable_run,
    lease::RenewalUnanswered,
    recovery_entries,
};
pub use tokeira_types::SHARDS_RECOVERED_AT_ONCE;
use tokeira_types::{ShardEpoch, ShardId};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{
    activity_timeout::{ActivityTrackingEntry, ActivityTrackingState, TrackedActivity},
    broker::InMemoryBroker,
    nexus::{
        CompletionCallbackTrackingEntry, CompletionCallbackTrackingState, NexusTimeoutEntry,
        NexusTimeoutTrackingState,
    },
    timeout::{WorkflowTimeoutEntry, WorkflowTimeoutTrackingState},
    wft_timeout::{WftTimeoutEntry, WftTimeoutKind, WftTimeoutTrackingState},
};

#[cfg(test)]
use crate::{
    lane::LaneHandle,
    runtime::ActivityRetryDeps,
    scanner::{command_for_due_timer, pick_lane_for_run_key, settle_failed_due_timer},
};
#[cfg(test)]
use tokeira_storage::DueTimer;

/// Observability summary produced by a shard sweep.
///
/// Pure counters of what the sweep reconstructed; carries no correctness weight,
/// it exists so callers can log and meter recovery work.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepResult {
    pub workflow_tasks_republished: usize,
    pub activity_tasks_republished: usize,
    pub due_timers_injected: usize,
    pub stale_timer_rows_deleted: usize,
    pub workflow_timeout_entries_reconstructed: usize,
    pub wft_timeout_entries_reconstructed: usize,
    pub activity_tracking_entries_reconstructed: usize,
    pub nexus_timeout_entries_reconstructed: usize,
    pub completion_callback_entries_reconstructed: usize,
    pub expired_sticky_claims_cleared: usize,
}

impl SweepResult {
    /// Add another part of the sweep's counts to these. Every field is named,
    /// so a new counter cannot be left out of the sum.
    pub fn absorb(&mut self, other: Self) {
        let Self {
            workflow_tasks_republished,
            activity_tasks_republished,
            due_timers_injected,
            stale_timer_rows_deleted,
            workflow_timeout_entries_reconstructed,
            wft_timeout_entries_reconstructed,
            activity_tracking_entries_reconstructed,
            nexus_timeout_entries_reconstructed,
            completion_callback_entries_reconstructed,
            expired_sticky_claims_cleared,
        } = other;
        self.workflow_tasks_republished += workflow_tasks_republished;
        self.activity_tasks_republished += activity_tasks_republished;
        self.due_timers_injected += due_timers_injected;
        self.stale_timer_rows_deleted += stale_timer_rows_deleted;
        self.workflow_timeout_entries_reconstructed += workflow_timeout_entries_reconstructed;
        self.wft_timeout_entries_reconstructed += wft_timeout_entries_reconstructed;
        self.activity_tracking_entries_reconstructed += activity_tracking_entries_reconstructed;
        self.nexus_timeout_entries_reconstructed += nexus_timeout_entries_reconstructed;
        self.completion_callback_entries_reconstructed += completion_callback_entries_reconstructed;
        self.expired_sticky_claims_cleared += expired_sticky_claims_cleared;
    }
}

/// Runs the sweep decodes per page of recovery candidates; it holds one page
/// of states at a time.
pub(crate) const RECOVERY_PAGE: usize = 100;

/// Runs the sweep repairs at once: a whole page of candidates, or a whole page
/// of either home walk, which is smaller. The page is already read and held,
/// so repairing all of it together holds nothing more. Each repair is its own
/// one-run transaction on rows no other run's repair writes, and its fence
/// read takes the lease row `FOR KEY SHARE`, which concurrent readers share,
/// so the repairs do not conflict with one another. They take connections in the
/// `maintenance` class: whatever is free, and one turn in each round, as commits
/// and reads have, while every connection the node holds is in use.
const REPAIRS_AT_ONCE: NonZeroUsize = NonZeroUsize::new(RECOVERY_PAGE).expect("a page holds runs");

/// Rows the sweep reads per page of due timers. A timer row is a few dozen
/// bytes.
#[cfg(test)]
const DUE_TIMER_PAGE: usize = 500;

/// Test lifecycle driver: reconstruct while non-serving, activate, then give
/// the ordinary activity and timer processing paths their first opportunity.
#[cfg(test)]
async fn recover_fixture<R, S>(
    shard_id: ShardId,
    repo: &R,
    broker: &InMemoryBroker,
    lanes: &[LaneHandle],
    lane_count: usize,
    workflow_timeout_tracking: &WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &WftTimeoutTrackingState,
    activity_tracking: &ActivityTrackingState,
    nexus_timeout_tracking: &NexusTimeoutTrackingState,
    completion_callback_tracking: &CompletionCallbackTrackingState,
    retry_deps: &ActivityRetryDeps<S>,
) -> Result<SweepResult>
where
    R: RunRepository + ?Sized,
    S: RunRepository + 'static,
{
    let owner = retry_deps.shard_owner.clone();
    let acquisition = {
        let mut owner = owner.write().unwrap();
        let epoch = owner.epoch_of(shard_id).unwrap_or(ShardEpoch::ZERO);
        owner.record_acquired(shard_id, epoch);
        owner.acquisition(shard_id).unwrap()
    };
    let repair = RepairAcquisition {
        fence: owner.read().unwrap().fence_at(shard_id, acquisition.epoch),
        owner: owner.clone(),
        acquisition: acquisition.clone(),
        max_retries: 3,
    };
    let mut result = sweep_shard_inner(
        shard_id,
        repo,
        broker,
        workflow_timeout_tracking,
        wft_timeout_tracking,
        activity_tracking,
        nexus_timeout_tracking,
        completion_callback_tracking,
        &repair,
        retry_deps.clock.as_ref(),
    )
    .await?;
    assert!(owner.write().unwrap().activate_acquisition(&acquisition));
    let now = OffsetDateTime::now_utc();
    let timers = fire_due_timers(shard_id, repo, lanes, lane_count, now, DUE_TIMER_PAGE).await?;
    result.due_timers_injected = timers.submitted;
    result.stale_timer_rows_deleted = timers.deleted;
    Ok(result)
}

/// Acquisition identity and captured durable fence retained across every retry.
#[derive(Debug)]
pub(crate) struct RepairAcquisition {
    pub(crate) owner: Arc<std::sync::RwLock<crate::shard::ShardOwner>>,
    pub(crate) acquisition: crate::shard::ShardAcquisition,
    pub(crate) max_retries: u32,
    // Never read the current owner's fence on retry: a replacement may already
    // hold this home, while this work still belongs to the old acquisition.
    pub(crate) fence: WriteFence,
}

impl RepairAcquisition {
    pub(crate) fn validate(&self) -> Result<()> {
        crate::serving_gate::validate(&self.owner, &self.acquisition)
    }
}

/// The repairs of one recovery.
///
/// The first one that fails decides the recovery, but the shard is given up only
/// once the others have ended too. So that this doesn't take long, each ends as
/// soon as it can. One that stands in line for a connection leaves the line. One
/// that has a connection finishes the call that it is in, which may be in the
/// middle of a transaction. None starts a further call. The shard then stays
/// silent for at most [`ANSWER_LIMIT`] more, however long the line is.
#[derive(Debug)]
struct Repairs<'a> {
    acquisition: &'a RepairAcquisition,
    /// Cancelled once one has failed.
    failed: CancellationToken,
}

/// The end of a repair that would have gone on if another one hadn't failed.
#[derive(Debug, thiserror::Error)]
#[error("another repair of the same recovery failed")]
struct EndedByAnother;

impl<'a> Repairs<'a> {
    fn under(acquisition: &'a RepairAcquisition) -> Self {
        Self {
            acquisition,
            failed: CancellationToken::new(),
        }
    }

    /// An error if the recovery may not go on: its acquisition is over, or a
    /// repair has failed.
    fn validate(&self) -> Result<()> {
        self.acquisition.validate()?;
        if self.failed.is_cancelled() {
            return Err(EndedByAnother.into());
        }
        Ok(())
    }

    /// What the store answers to a repair's `call`, as [`recovery_answer`] says,
    /// unless another repair fails while the call stands in line.
    async fn answer<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        answer_unless(ANSWER_LIMIT, call, self.failed.cancelled())
            .await
            .unwrap_or_else(|unanswered| {
                Err(match unanswered {
                    Unanswered::Silent => no_answer(),
                    Unanswered::LeftLine => EndedByAnother.into(),
                })
            })
    }

    /// Only a failure that ends the take may cancel sibling repairs. A run
    /// that cannot be decoded retains its rows for a future owner. Every start
    /// must load it again, so those rows cannot authorize a write. Report the
    /// skip before installing any tracking from an earlier candidate read.
    fn tell_others(&self, run_key: tokeira_types::RunKey, repaired: Result<()>) -> Result<bool> {
        match repaired {
            Ok(()) => Ok(true),
            Err(error) if skip_unreadable_run(run_key, "shard repair", &error) => Ok(false),
            Err(error) => {
                self.failed.cancel();
                Err(error)
            }
        }
    }

    async fn repair<R: RunRepository + ?Sized>(
        &self,
        repo: &R,
        run_key: tokeira_types::RunKey,
    ) -> Result<bool> {
        self.tell_others(run_key, self.repair_all(repo, run_key).await)
    }

    async fn repair_activity<R: RunRepository + ?Sized>(
        &self,
        repo: &R,
        run_key: tokeira_types::RunKey,
    ) -> Result<bool> {
        self.tell_others(run_key, self.repair_activity_pages(repo, run_key).await)
    }

    async fn repair_activity_pages<R: RunRepository + ?Sized>(
        &self,
        repo: &R,
        run_key: tokeira_types::RunKey,
    ) -> Result<()> {
        let RepairAcquisition {
            acquisition,
            max_retries,
            fence,
            ..
        } = self.acquisition;
        let mut after = None::<tokeira_storage::ActivityRepairCursor>;
        let mut restarts = 0u32;
        loop {
            self.validate()?;
            let result = self
                .answer(repo.reconcile_activity_dispatch_page(
                    acquisition.shard_id,
                    run_key,
                    after,
                    fence.clone(),
                ))
                .await;
            // A completed old-generation page may have repaired durable rows,
            // but cannot grant serving rights or install replacement tracking.
            self.validate()?;
            match result {
                Err(error)
                    if error.is::<tokeira_storage::ActivityDispatchRepairConflict>()
                        && restarts < *max_retries =>
                {
                    restarts += 1;
                    after = None;
                }
                result => {
                    let page = result
                        .with_context(|| format!("repair activity dispatch for {run_key:?}"))?;
                    let Some(next) = page.continuation else {
                        return Ok(());
                    };
                    if let Some(previous) = after {
                        if previous.observed_seq != next.observed_seq {
                            restarts += 1;
                            anyhow::ensure!(
                                restarts <= *max_retries,
                                "activity repair state kept changing for {run_key:?}"
                            );
                        } else {
                            anyhow::ensure!(
                                previous != next,
                                "activity repair made no progress for {run_key:?}"
                            );
                        }
                    }
                    after = Some(next);
                }
            }
        }
    }

    async fn repair_all<R: RunRepository + ?Sized>(
        &self,
        repo: &R,
        run_key: tokeira_types::RunKey,
    ) -> Result<()> {
        let RepairAcquisition {
            acquisition,
            max_retries,
            fence,
            ..
        } = self.acquisition;
        for attempt in 0..=*max_retries {
            self.validate()?;
            let repaired = self
                .answer(repo.reconcile_workflow_dispatch_run(
                    acquisition.shard_id,
                    run_key,
                    fence.clone(),
                ))
                .await;
            match repaired {
                Err(error)
                    if error.is::<tokeira_storage::WorkflowDispatchRepairConflict>()
                        && attempt < *max_retries =>
                {
                    continue;
                }
                result => {
                    result.with_context(|| format!("repair workflow dispatch for {run_key:?}"))?
                }
            }
            metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_REPAIRS_TOTAL).increment(1);
            self.validate()?;
            self.answer(repo.reconcile_outbound_run(acquisition.shard_id, run_key, fence.clone()))
                .await
                .with_context(|| format!("repair outbound operations for {run_key:?}"))?;
            self.validate()?;
            return self.repair_activity_pages(repo, run_key).await;
        }
        unreachable!("last repair attempt returns")
    }
}

/// The results of repairs that ran together, or the failure that decided the
/// recovery. The repairs that it ended can come before it, and what they say
/// isn't the cause.
fn all_repaired<T>(repaired: impl IntoIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let mut results = Vec::new();
    let mut ended = None;
    for result in repaired {
        match result {
            Ok(result) => results.push(result),
            Err(error) if error.is::<EndedByAnother>() => ended = Some(error),
            Err(failure) => return Err(failure),
        }
    }
    ended.map_or(Ok(results), Err)
}

/// One node liveness window for a store answer during recovery or a deletion
/// read. Time waiting for a connection does not count.
pub(crate) const ANSWER_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The renewer can keep a stuck take alive indefinitely. Allow one full
/// node liveness window per store answer, however many pages a shard needs.
/// Even after a lost commit reply, the next sweep reconciles from durable
/// state again.
///
/// The wait for a connection doesn't count. A node recovers
/// [`SHARDS_RECOVERED_AT_ONCE`] shards with up to [`REPAIRS_AT_ONCE`] repairs
/// each, and on a busy node the last of all those can stand in line for longer
/// than this. A recovery that failed over it would leave the shard silent, repair
/// every run again, and stand in the same line. The wait has an end all the same.
/// Each class has its turn as connections free. If none do, the renewals of what
/// lets this node recover the shard wait as well, and the recovery ends with it:
/// with the shard's lease on a node that has a controller, and with the
/// cluster's claim in a process that runs alone, which renews no shard's lease.
///
/// A repair without an answer ends the recovery. It may still commit after that,
/// even once the shard serves again. As a rule the epoch shuts it out: every
/// repair checks it in its own transaction, and giving the shard up raises it.
/// In two cases it doesn't:
///
/// - The release was lost, and the same node takes the shard again before its
///   lease lapses. That only refreshes the lease, at the same epoch.
/// - The process runs alone. Its repairs check no epoch.
///
/// Neither does harm. The shard serves only after another recovery, which has
/// repaired the same rows from the run's stored state. If a commit has changed
/// one of them since, DSQL refuses the late repair, because both write the same
/// row. A repair never changes a run's state, so at worst it offers work that is
/// done, and that state refuses it when it is to start. A late mark on a reset
/// that nobody goes on writing (`crate::purge`) is as harmless: the next reset
/// writes under a run key of its own.
pub(crate) async fn recovery_answer<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    answer_within(ANSWER_LIMIT, call)
        .await
        .unwrap_or_else(|| Err(no_answer()))
}

/// What a recovery's `read` answers, within the same limit.
///
/// It changes nothing, so one without an answer is made once more, over another
/// connection. A connection that has fallen silent then costs the shard those
/// seconds, and not a new recovery of all its runs. If the second one gets no
/// answer either, the store itself is silent, and the recovery ends.
pub(crate) async fn recovery_read<T, F>(mut read: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    if let Some(answer) = answer_within(ANSWER_LIMIT, read()).await {
        return answer;
    }
    tracing::warn!(error = %no_answer(), "asking again over another connection");
    recovery_answer(read()).await
}

fn no_answer() -> anyhow::Error {
    anyhow!("shard recovery store call exceeded {ANSWER_LIMIT:?}")
}

pub(crate) async fn sweep_shard_inner<R>(
    shard_id: ShardId,
    repo: &R,
    broker: &InMemoryBroker,
    workflow_timeout_tracking: &WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &WftTimeoutTrackingState,
    activity_tracking: &ActivityTrackingState,
    nexus_timeout_tracking: &NexusTimeoutTrackingState,
    completion_callback_tracking: &CompletionCallbackTrackingState,
    repair: &RepairAcquisition,
    clock: &dyn tokeira_clock::Clock,
) -> Result<SweepResult>
where
    R: RunRepository + ?Sized,
{
    let repair = &Repairs::under(repair);
    let mut result = SweepResult::default();

    // Every run whose stored state holds work to rebuild, a page at a time:
    // its speculative task is republished, and its normal intent, timeouts and
    // callbacks are tracked again, all from one decode of its state
    // (recovery-index Requirement 4). Runs with nothing to rebuild are never
    // read.
    let mut cursor: Option<RecoveryCursor> = None;
    loop {
        repair.validate()?;
        let page = recovery_read(|| {
            repo.list_recovery_candidates_for_shard(shard_id, cursor.as_ref(), RECOVERY_PAGE)
        })
        .await?;
        repair.validate()?;
        // The page's runs are repaired and tracked together: each run's repair
        // and tracking depend on that run alone, and every tracking set takes
        // its entries in any order.
        let recovered =
            crate::bounded::run_bounded(&page.states, REPAIRS_AT_ONCE, |state| async move {
                let mut result = SweepResult::default();
                if !repair.repair(repo, state.run_key).await? {
                    return Ok(result);
                }
                if state.pending_workflow_task.as_ref().is_some_and(|pending| {
                    pending.task_type == tokeira_kernel::WorkflowTaskType::Speculative
                }) && let Some(task) = recovery_entries(state).dispatchable_workflow_task
                {
                    // Recovery republishes the same derived envelope as the hot
                    // path. The fresh broker has no poller observations, so it
                    // safely selects the supplied normal fallback without mutating
                    // durable affinity.
                    let source = crate::workflow_delivery::workflow_task_source(state);
                    broker
                        .publish_speculative_workflow_task(task, source, None)
                        .await;
                    result.workflow_tasks_republished += 1;
                }
                result.absorb(track_stored_waits(
                    state,
                    shard_id,
                    workflow_timeout_tracking,
                    wft_timeout_tracking,
                    activity_tracking,
                    nexus_timeout_tracking,
                    completion_callback_tracking,
                    clock.now(),
                ));
                #[cfg(test)]
                wft_timeout_tracking.pause_recovery().await?;
                repair.validate()?;
                Ok::<_, anyhow::Error>(result)
            })
            .await;
        for part in all_repaired(recovered)? {
            result.absorb(part);
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }

    {
        // Recovery flags establish missing wanted rows. The complete home index
        // supplies the complementary walk: closed/excluded runs and orphans can
        // still own stale rows, including sticky rows outside the queue index.
        let limit = std::num::NonZeroU32::new(64).expect("nonzero repair page");
        let mut after = None;
        loop {
            repair.validate()?;
            let keys =
                recovery_read(|| repo.list_workflow_dispatch_for_home(shard_id, after, limit))
                    .await?;
            repair.validate()?;
            let exhausted = keys.len() < limit.get() as usize;
            after = keys.last().copied();
            let repaired =
                crate::bounded::run_bounded(keys, REPAIRS_AT_ONCE, |key| repair.repair(repo, key))
                    .await;
            all_repaired(repaired)?;
            if exhausted {
                break;
            }
        }
        repair.validate()?;
    }
    {
        // The queue index omits pre-upgrade NULL digests. The complete home
        // walk also finds stale rows for closed/non-candidate runs and orphans.
        // Positions advance independently of repairs that delete those rows.
        let limit = std::num::NonZeroU32::new(64).expect("nonzero activity repair page");
        let mut after = None;
        let mut last_run = None;
        loop {
            repair.validate()?;
            let page =
                recovery_read(|| repo.list_activity_dispatch_home_page(shard_id, after, limit))
                    .await?;
            repair.validate()?;
            // Positions come in run order, so a run's positions are adjacent
            // and each run is repaired once, never twice at the same time.
            let mut runs = Vec::new();
            for position in page.candidates {
                if last_run != Some(position.run_key) {
                    runs.push(position.run_key);
                    last_run = Some(position.run_key);
                }
            }
            let repaired = crate::bounded::run_bounded(runs, REPAIRS_AT_ONCE, |run| {
                repair.repair_activity(repo, run)
            })
            .await;
            all_repaired(repaired)?;
            after = page.last_examined.or(after);
            if page.exhausted {
                break;
            }
        }
        repair.validate()?;
    }
    Ok(result)
}

/// Track all that a run waits for by its stored `state`: its own timeouts and those of its
/// workflow task, activities and Nexus operations, and the callbacks that it still owes.
///
/// The sweep of a shard does this for each run, and [`crate::lost_answers`] for a run whose
/// commit has no answer. The latter reads the state while the run goes on, so a later commit can
/// be tracked by now. What this acquisition tracks stays therefore, with two exceptions. A
/// workflow task's deadline gives way to a later one. An activity takes `state` if that is later
/// than the state it has, since an earlier activity can have had its ID. A scanner that read the
/// run between the two then doesn't remove it. The rest needs no comparison. The timeouts of a
/// run never change, and an operation or a callback never gets the key of an earlier one.
///
/// Each deadline counts from its stored time, so one that is past is due at once. If the run has
/// gone on since `state`, an entry can be left over. It costs one refused command or one read.
pub(crate) fn track_stored_waits(
    state: &tokeira_kernel::WorkflowState,
    shard_id: ShardId,
    workflow_timeout_tracking: &WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &WftTimeoutTrackingState,
    activity_tracking: &ActivityTrackingState,
    nexus_timeout_tracking: &NexusTimeoutTrackingState,
    completion_callback_tracking: &CompletionCallbackTrackingState,
    now: time::OffsetDateTime,
) -> SweepResult {
    let entries = recovery_entries(state);
    let run_key = state.run_key;
    let mut result = SweepResult::default();
    if let Some(entry) = entries.workflow_timeout {
        let entry = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key,
            shard_id,
            workflow_execution_timeout: entry.workflow_execution_timeout,
            workflow_run_timeout: entry.workflow_run_timeout,
            started_at: entry.started_at,
            workflow_start_delay: entry.workflow_start_delay,
            first_run_started_at: entry.first_run_started_at,
            has_retry_policy: entry.has_retry_policy,
        };
        let tracked = &workflow_timeout_tracking.inner;
        tracked.insert_missing(run_key, shard_id, entry);
        result.workflow_timeout_entries_reconstructed += 1;
    }
    if let Some(entry) = entries.started_workflow_task {
        wft_timeout_tracking.insert(WftTimeoutEntry {
            kind: WftTimeoutKind::StartToClose,
            run_key,
            shard_id,
            transition_seq: state.transition_seq,
            logical_seq: entry.logical_seq,
            started_event_id: entry.started_event_id,
            started_at: entry.started_at,
            workflow_task_timeout: entry.workflow_task_timeout,
        });
        result.wft_timeout_entries_reconstructed += 1;
    }
    if let Some(entry) = entries.sticky_deadline {
        // Recovery must not grant a fresh sticky window, even for an overdue task. The deadline
        // is fixed at schedule time
        // (service/history/workflow/task_generator.go:433-446 @ v1.32.0).
        wft_timeout_tracking.insert(WftTimeoutEntry {
            kind: WftTimeoutKind::ScheduleToStart,
            run_key,
            shard_id,
            transition_seq: state.transition_seq,
            logical_seq: entry.logical_seq,
            started_event_id: 0,
            started_at: entry.deadline,
            workflow_task_timeout: time::Duration::ZERO,
        });
        result.wft_timeout_entries_reconstructed += 1;
    }
    for entry in entries.activities {
        let activity = state.activities.get(&entry.activity_id);
        // Restore the last heartbeat and the current attempt's dispatch time. Only
        // schedule-to-close spans retries (service/history/workflow/activity.go:66-82 and
        // service/history/workflow/timer_sequence.go:312-323,343-355,428-438 @ v1.32.0).
        let tracked = TrackedActivity {
            entry: ActivityTrackingEntry {
                timeouts: activity.map(crate::activity_timeout::ActivityTimeouts::from),
                run_key,
                shard_id,
                activity_id: entry.activity_id.clone(),
                original_scheduled_at: entry.original_scheduled_at,
                last_dispatched_at: entry
                    .current_attempt_scheduled_at
                    .unwrap_or(entry.original_scheduled_at),
                started_at: entry.started_at,
                last_heartbeat_at: entry.last_heartbeat_at,
                cancel_requested: activity.is_some_and(|activity| activity.cancel_requested),
            },
            image: Some(state.transition_seq),
        };
        let key = (run_key, entry.activity_id);
        activity_tracking
            .inner
            .upsert_if(key, shard_id, |held| match held.zip(activity) {
                // The same state again must not make a timeout due that failed just now. It waits
                // for the scanner's next full pass.
                Some((held, _)) if held.image >= Some(state.transition_seq) => None,
                Some((mut held, activity)) => {
                    held.adopt(state.transition_seq, activity).then_some(held)
                }
                None => Some(tracked),
            });
        result.activity_tracking_entries_reconstructed += 1;
    }
    let eligibility = activity_tracking.eligibility.recovery();
    eligibility.record_unstarted(state, shard_id, now);
    for entry in entries.nexus_timeouts {
        let operation = state.pending_nexus_operations.get(&entry.operation_id);
        let key = (run_key, entry.operation_id.clone());
        let entry = NexusTimeoutEntry {
            timeouts: operation.map(crate::nexus::NexusTimeouts::from),
            run_key,
            shard_id,
            operation_id: entry.operation_id,
            scheduled_event_id: entry.scheduled_event_id,
            scheduled_at: entry.scheduled_at,
        };
        let tracked = &nexus_timeout_tracking.inner;
        tracked.insert_missing(key, shard_id, entry);
        result.nexus_timeout_entries_reconstructed += 1;
    }
    for entry in entries.completion_callbacks {
        let callback_index = entry.callback_index;
        let callback = state.completion_callbacks.get(callback_index);
        let entry = CompletionCallbackTrackingEntry {
            // The delivery of a Scheduled callback may be lost. Unknown timing requests an
            // immediate authoritative reload.
            timing: callback
                .filter(|callback| callback.state != tokeira_kernel::CallbackState::Scheduled)
                .map(crate::nexus::CompletionCallbackTiming::from),
            run_key,
            shard_id,
            callback_index,
        };
        let tracked = &completion_callback_tracking.inner;
        tracked.insert_missing((run_key, callback_index), shard_id, entry);
        result.completion_callback_entries_reconstructed += 1;
    }
    result
}

/// What firing a shard's due timers did.
#[cfg(test)]
#[derive(Debug, Default)]
struct DueTimerPass {
    /// Timers handed to their run's lane and committed.
    submitted: usize,
    /// Rows of runs that have closed or gone, deleted.
    deleted: usize,
}

/// Fire a shard's due timers a page at a time, exactly as the timer scanner
/// does.
///
/// Each timer is submitted with the scanner's command, so the workflow start
/// delay elapses rather than firing as a user timer. A row the kernel rejects
/// because its run is gone is deleted, and any other rejection or failure is
/// left for the scanner, so one stale or failing row never aborts the sweep
/// (the kernel rejects a stale `TimerDue` as a harmless no-op). The cursor
/// advances past every row it reads, so the pass ends even when rows stay.
#[cfg(test)]
async fn fire_due_timers<R>(
    shard_id: ShardId,
    repo: &R,
    lanes: &[LaneHandle],
    lane_count: usize,
    now: OffsetDateTime,
    page_size: usize,
) -> Result<DueTimerPass>
where
    R: RunRepository + ?Sized,
{
    let page_size = page_size.max(1);
    let mut pass = DueTimerPass::default();
    let mut after: Option<DueTimer> = None;
    loop {
        let page = repo
            .list_due_timers_for_shard(shard_id, now, after.as_ref(), page_size)
            .await?
            .found;
        let more = page.len() == page_size;
        after = page.last().cloned();
        for due in page {
            let lane = pick_lane_for_run_key(lanes, lane_count, due.run_key).clone();
            match lane
                .submit(due.run_key, command_for_due_timer(due.clone(), now))
                .await
            {
                Ok(_) => pass.submitted += 1,
                Err(error) => {
                    pass.deleted += usize::from(
                        settle_failed_due_timer(repo, Some(shard_id), &due, &error).await,
                    );
                }
            }
        }
        if !more {
            return Ok(pass);
        }
    }
}

/// Periodically renew a shard lease until cancelled or fenced.
///
/// Loops on `interval`, calling `renew_bundle` to refresh the lease's expiry
/// under the held `epoch`. A `Rejected` outcome means another node has taken the
/// shard (this node is fenced), so it signals `on_lost` and stops immediately;
/// transient renewal errors are tolerated up to `max_retries` consecutive
/// failures before also signalling loss, so a brief storage blip does not
/// surrender an otherwise-owned shard. `on_lost` is a one-shot, fired at most
/// once; the caller uses it to tear the shard down. Cancelling `cancel` (e.g. on
/// graceful relinquish) exits without signalling loss, and ends a renewal in
/// its midst.
///
/// The renewer of an acquired shard knows when its lease ends and states that
/// as each renewal's deadline. A renewal therefore waits for a connection as
/// long as the lease lasts: on a node whose connections are all in use, or
/// that can open none, it fails only once there is no lease left to keep.
/// Then the shard is given up with one warning, and the node's other shards
/// stay. A renewal that has its connection and gets no answer from the store
/// ([`RenewalUnanswered`]) is asked for again until the lease ends.
///
/// This function has no acquisition to ask, so it states no deadline.
pub async fn run_lease_renewer<R>(
    repo: Arc<R>,
    shard_id: ShardId,
    owner: String,
    node_endpoint: String,
    epoch: ShardEpoch,
    interval: tokio::time::Duration,
    max_retries: u32,
    cancel: CancellationToken,
    on_lost: oneshot::Sender<()>,
) where
    R: LeaseRepository + 'static,
{
    run_lease_renewer_scoped(
        repo,
        shard_id,
        owner,
        node_endpoint,
        epoch,
        interval,
        max_retries,
        cancel,
        on_lost,
        None,
    )
    .await;
}

pub(crate) async fn run_lease_renewer_scoped<R>(
    repo: Arc<R>,
    shard_id: ShardId,
    owner: String,
    node_endpoint: String,
    epoch: ShardEpoch,
    interval: tokio::time::Duration,
    max_retries: u32,
    cancel: CancellationToken,
    on_lost: oneshot::Sender<()>,
    acquisition: Option<crate::shard::ShardAcquisition>,
) where
    R: LeaseRepository + 'static,
{
    let mut failures = 0u32;
    let mut on_lost = Some(on_lost);

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(interval) => {}
        }

        let started = tokio::time::Instant::now();
        let deadline = acquisition.as_ref().and_then(|acquisition| {
            *acquisition
                .deadline
                .lock()
                .expect("acquisition deadline lock poisoned")
        });
        let renewal = repo.renew_bundle(
            shard_id,
            owner.clone(),
            epoch,
            node_endpoint.clone(),
            deadline,
        );
        let in_time = async {
            let Some(deadline) = deadline else {
                return Some(renewal.await);
            };
            match tokio::time::timeout_at(deadline, renewal).await {
                Ok(outcome) if started < deadline && tokio::time::Instant::now() < deadline => {
                    Some(outcome)
                }
                _ => None,
            }
        };
        let outcome = tokio::select! {
            biased;
            // The shard is released or the node stops: no one needs the lease,
            // so the renewal leaves the line to work that is needed. One
            // already sent changes nothing after a release, which moves the
            // epoch on.
            _ = cancel.cancelled() => break,
            outcome = in_time => outcome,
        };
        let Some(outcome) = outcome else {
            tracing::warn!(
                shard_id = ?shard_id,
                waited_ms = started.elapsed().as_millis(),
                "gave up a shard: its lease ended before a renewal could finish"
            );
            cancel.cancel();
            if let Some(tx) = on_lost.take() {
                let _ = tx.send(());
            }
            break;
        };
        if matches!(
            outcome,
            Ok(LeaseOutcome::Renewed { .. } | LeaseOutcome::Acquired { .. })
        ) && let Some(acquisition) = &acquisition
            && let Some(duration) = repo.bundle_lease_duration()
        {
            let duration = std::time::Duration::try_from(duration)
                .expect("repository grants positive lease duration");
            // Request start is no later than the repository's timestamp, so this
            // deadline never extends admission beyond the granted durable lease.
            *acquisition
                .deadline
                .lock()
                .expect("acquisition deadline lock poisoned") = Some(started + duration);
        }
        match outcome {
            Ok(LeaseOutcome::Renewed { .. }) => {
                failures = 0;
            }
            Ok(LeaseOutcome::Rejected { .. }) => {
                cancel.cancel();
                if let Some(tx) = on_lost.take() {
                    let _ = tx.send(());
                }
                break;
            }
            Ok(LeaseOutcome::Acquired { .. }) => {
                failures = 0;
            }
            // Not one of the failures counted below, which end the lease after
            // a few: a store that is silent for longer than a renewal may answer
            // again before the lease has run out, and the deadline ends it soon
            // enough if not.
            Err(error) if error.is::<RenewalUnanswered>() => {
                tracing::warn!(shard_id = ?shard_id, "{error}; asking again");
            }
            Err(error) => {
                failures += 1;
                tracing::warn!(
                    ?error,
                    shard_id = ?shard_id,
                    failures,
                    "lease renewer failed to renew shard lease"
                );
                if failures > max_retries {
                    cancel.cancel();
                    if let Some(tx) = on_lost.take() {
                        let _ = tx.send(());
                    }
                    break;
                }
            }
        }
    }
}

pub(crate) fn lease_rejected_error(shard_id: ShardId) -> anyhow::Error {
    anyhow!("shard lease rejected for {:?}", shard_id)
}

#[cfg(test)]
mod renewal_tests;

#[cfg(test)]
mod tests {
    use tokeira_storage::WriteFence;
    // These tests use `ShardEpoch::ZERO` intentionally: they exercise recovery
    // sweep logic against an InMemoryStore with no placement controller. Fencing
    // is not relevant here — the tests validate timeout reconstruction, not
    // commit ownership.
    use super::*;
    use crate::{
        broker::{InMemoryActivityBroker, InMemoryBroker},
        lane::{DispatchPublisher, LaneConfig, LaneHandle, spawn_lane},
        shard::ShardOwner,
    };
    use proptest::prelude::*;
    use std::sync::RwLock;
    use time::Duration;
    use tokeira_kernel::{
        ActivityOp, ActivityState, BasicKernel, DispatchOp, LoadedRun, PendingNexusOperation,
        PendingWorkflowTask, Priority, TimerOp, TimerState, Transition, WorkflowState,
    };
    use tokeira_storage::{CommitResult, InMemoryStore};
    use tokeira_types::{
        ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId, QueueKey, RunId, RunKey,
        SearchAttributes, ShardEpoch, ShardId, TaskKind, TaskQueueName, TransitionSeq,
        WorkerIdentity, WorkflowId, WorkflowType,
    };

    /// Retry/reconciliation deps over the SAME store the sweep reads, with
    /// the activity broker the test polls. No placement controller, no
    /// deployment registry — mirroring the sweep tests' epoch-zero setup.
    fn sweep_retry_deps(
        store: &InMemoryStore,
        activity_broker: &InMemoryActivityBroker,
        shard_count: u32,
    ) -> ActivityRetryDeps<InMemoryStore> {
        ActivityRetryDeps {
            repo: Arc::new(store.clone()),
            shard_owner: Arc::new(RwLock::new(ShardOwner::new(shard_count))),
            controller_managed_placement: false,
            max_occ_retries: 3,
            broker: activity_broker.clone(),
            delivery: None,
            delivery_metrics: crate::DeliveryMetrics::new(),
            tracking: ActivityTrackingState::default(),
            worker_deployment_registry: Arc::new(RwLock::new(None)),
            lanes: Vec::new(),
            clock: tokeira_clock::system_clock(),
        }
    }

    #[derive(Clone)]
    struct NoopPublisher;

    #[async_trait::async_trait]
    impl DispatchPublisher for NoopPublisher {
        async fn publish(
            &self,
            _run_key: RunKey,
            _execution_home: ShardId,
            _ops: &[DispatchOp],
        ) -> anyhow::Result<()> {
            Ok(())
        }
        async fn submit_to_run(
            &self,
            _run_key: RunKey,
            _command: tokeira_kernel::Command,
        ) -> anyhow::Result<CommitResult> {
            Ok(CommitResult::Applied {
                new_state: sample_state(RunKey::new()),
            })
        }
    }

    fn fixed_now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
    }

    fn sample_state(run_key: RunKey) -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key,
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("wf".into()),
            run_id: RunId::new(),
            workflow_type: WorkflowType("wf".into()),
            task_queue: TaskQueueName("q".into()),
            deployment: None,
            build_id: None,
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq(1),
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq(1),
            pending_workflow_task: Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: tokeira_kernel::WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 1,
                scheduled_at: fixed_now(),
                started_event_id: None,
                started_at: None,
                attempt: 1,
            }),
            previous_started_event_id: 0,
            workflow_task_attempt: 1,
            workflow_task_attempts_since_last_success: 0,
            workflow_task_build: None,
            workflow_task_redirect_counter: 0,
            last_workflow_task_problem: None,
            sticky: None,
            pause_info: None,
            cancel_requested: false,
            wft_stamp: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: None,
            original_execution_run_id: None,
            reset_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            last_completion_result: None,
            activities: Default::default(),
            timers: Default::default(),
            children: Default::default(),
            closed_children_for_describe: None,
            pending_external_signals: Default::default(),
            pending_external_cancels: Default::default(),
            pending_updates: Default::default(),
            admitted_updates: Default::default(),
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
            pending_nexus_operations: Default::default(),
            versioning_info: None,
            worker_deployment_name: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: fixed_now(),
            first_run_started_at: None,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: std::collections::BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    fn start_transition(run_key: RunKey) -> Transition {
        Transition {
            expected_seq: TransitionSeq::ZERO,
            next_state: sample_state(run_key),
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        }
    }

    fn make_lanes(store: &InMemoryStore) -> (Vec<LaneHandle>, usize) {
        let shard_owner = Arc::new(RwLock::new(ShardOwner::new(1)));
        {
            let mut owner = shard_owner.write().expect("shard_owner lock poisoned");
            let _ = owner.record_acquired(ShardId(0), ShardEpoch::ZERO);
            owner.mark_active(ShardId(0));
        }
        let lane = spawn_lane(
            BasicKernel,
            store.clone(),
            NoopPublisher,
            shard_owner,
            ActivityTrackingState::default(),
            WorkflowTimeoutTrackingState::default(),
            crate::wft_timeout::WftTimeoutTrackingState::default(),
            NexusTimeoutTrackingState::default(),
            crate::update::UpdateRegistry::new(),
            LaneConfig::default(),
        );
        (vec![lane], 1)
    }

    #[tokio::test]
    async fn workflow_dispatch_recovery_preserves_stored_speculative_delivery() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition.next_state.next_workflow_task_seq = LogicalTaskSeq(2);
        transition
            .next_state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .task_type = tokeira_kernel::WorkflowTaskType::Speculative;
        let namespace_id = transition.next_state.namespace_id;
        assert!(matches!(
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let result = recover_fixture(
            ShardId(0),
            &store,
            &broker,
            &lanes,
            lane_count,
            &WorkflowTimeoutTrackingState::default(),
            &WftTimeoutTrackingState::default(),
            &ActivityTrackingState::default(),
            &NexusTimeoutTrackingState::default(),
            &CompletionCallbackTrackingState::default(),
            &sweep_retry_deps(&store, &activity_broker, 1),
        )
        .await
        .unwrap();
        assert_eq!(result.workflow_tasks_republished, 1);
        let queue = QueueKey {
            namespace_id,
            task_queue: TaskQueueName("q".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let (task, _) = broker
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("worker".into()),
                std::time::Duration::ZERO,
            )
            .await
            .unwrap()
            .unwrap()
            .into_queued()
            .unwrap();
        assert_eq!(task.run_key, run_key);
        assert_eq!(task.logical_seq, LogicalTaskSeq(1));
        assert!(
            store
                .list_workflow_dispatch_for_home(
                    ShardId(0),
                    None,
                    std::num::NonZeroU32::new(1).unwrap(),
                )
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn sweep_shard_reconstructs_started_workflow_task_timeouts() {
        let shard_count = 1u32;
        let store = InMemoryStore::with_shard_count(shard_count);
        let shard_id = ShardId(0);
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition.next_state.workflow_task_timeout = Duration::seconds(15);
        transition.next_state.pending_workflow_task = Some(PendingWorkflowTask {
            original_scheduled_at: None,
            advice: Default::default(),
            task_type: tokeira_kernel::WorkflowTaskType::Normal,
            schedule_to_start_deadline: None,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            logical_seq: LogicalTaskSeq(7),
            scheduled_event_id: 1,
            scheduled_at: fixed_now(),
            started_event_id: Some(9),
            started_at: Some(fixed_now() + Duration::seconds(2)),
            attempt: 2,
        });
        let result = store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));

        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let wts = WorkflowTimeoutTrackingState::default();
        let wfts = WftTimeoutTrackingState::default();
        let ats = ActivityTrackingState::default();
        let nts = NexusTimeoutTrackingState::default();

        let result = recover_fixture(
            shard_id,
            &store,
            &broker,
            &lanes,
            lane_count,
            &wts,
            &wfts,
            &ats,
            &nts,
            &CompletionCallbackTrackingState::default(),
            &sweep_retry_deps(&store, &activity_broker, shard_count),
        )
        .await
        .unwrap();

        assert_eq!(result.wft_timeout_entries_reconstructed, 1);
        let entries = wfts.snapshot();
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.run_key, run_key);
        assert_eq!(entry.shard_id, shard_id);
        assert_eq!(entry.logical_seq, LogicalTaskSeq(7));
        assert_eq!(entry.started_event_id, 9);
        assert_eq!(entry.started_at, fixed_now() + Duration::seconds(2));
        assert_eq!(entry.workflow_task_timeout, Duration::seconds(15));
    }

    #[tokio::test]
    async fn a_held_run_does_not_hold_back_the_rest_of_its_page() {
        let shard_count = 1u32;
        let store = InMemoryStore::with_shard_count(shard_count);
        let runs = [RunKey::new(), RunKey::new(), RunKey::new()];
        for run_key in runs {
            let mut transition = start_transition(run_key);
            transition.next_state.pending_workflow_task = Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: tokeira_kernel::WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 1,
                scheduled_at: fixed_now(),
                started_event_id: Some(2),
                started_at: Some(fixed_now()),
                attempt: 1,
            });
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap();
        }
        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let wts = WorkflowTimeoutTrackingState::default();
        let wfts = WftTimeoutTrackingState::default();
        let ats = ActivityTrackingState::default();
        let nts = NexusTimeoutTrackingState::default();
        let callbacks = CompletionCallbackTrackingState::default();
        let deps = sweep_retry_deps(&store, &activity_broker, shard_count);
        let (held, release) = wfts.pause_next_recovery();
        let sweep = recover_fixture(
            ShardId(0),
            &store,
            &broker,
            &lanes,
            lane_count,
            &wts,
            &wfts,
            &ats,
            &nts,
            &callbacks,
            &deps,
        );
        // One run stays held at the pause. The others of its page must still
        // recover: a sweep that repaired its runs one at a time would never
        // reach them, and this check would give up.
        let check = async {
            held.await.unwrap();
            let mut turns = 0;
            while wfts.snapshot().len() < runs.len() {
                turns += 1;
                assert!(
                    turns < 10_000,
                    "the page's other runs waited on the held one"
                );
                tokio::task::yield_now().await;
            }
            release.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(sweep, check);
        assert_eq!(
            result.unwrap().wft_timeout_entries_reconstructed,
            runs.len()
        );
    }

    // ── Property 5: Workflow task sweep completeness ─
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 4.1, 4.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn workflow_task_sweep_completeness(
            run_count in 1usize..5,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 4u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let ns = NamespaceId::new();
                let mut expected_runs = Vec::new();

                for idx in 0..run_count {
                    let run_key = RunKey::new();
                    let mut t = start_transition(run_key);
                    t.next_state.namespace_id = ns;
                    t.next_state.workflow_id =
                        WorkflowId(format!("wf-{idx}"));
                    let computed_shard = tokeira_types::execution_home_bundle(
                        t.next_state.namespace_id.0.as_bytes(), t.next_state.workflow_id.0.as_bytes(), shard_count);
                    let result = store
                        .commit_transition(
                            run_key,
                            t,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        result,
                        CommitResult::Applied { .. }
                    ));
                    if computed_shard == shard_id {
                        expected_runs.push(run_key);
                    }
                }

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let result = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                prop_assert_eq!(result.workflow_tasks_republished, 0);
                let mut polled = store.list_workflow_dispatch_for_home(shard_id, None, std::num::NonZeroU32::new(64).unwrap()).await.unwrap();
                polled.sort_by_key(|rk| rk.0);
                let mut expected_sorted =
                    expected_runs.clone();
                expected_sorted.sort_by_key(|rk| rk.0);
                prop_assert_eq!(polled, expected_sorted);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 6: Activity task sweep completeness ─
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 5.1, 5.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn activity_task_sweep_completeness(
            run_count in 1usize..5,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 4u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let ns = NamespaceId::new();
                let mut expected_runs = Vec::new();

                for idx in 0..run_count {
                    let run_key = RunKey::new();
                    let mut t = start_transition(run_key);
                    t.next_state.namespace_id = ns;
                    t.next_state.workflow_id =
                        WorkflowId(format!("wf-{idx}"));
                    let computed_shard = tokeira_types::execution_home_bundle(
                        t.next_state.namespace_id.0.as_bytes(), t.next_state.workflow_id.0.as_bytes(), shard_count);
                    let act_id = format!("act-{idx}");
                    let queue = QueueKey {
                        namespace_id: ns,
                        task_queue: TaskQueueName(
                            "q".into(),
                        ),
                        task_kind: TaskKind::Activity,
                        deployment: None,
                        build_id: None,
                    };
                    // The dispatch row's authoritative twin: the preparation
                    // gate republishes only rows whose run state still holds a
                    // matching unstarted, unpaused attempt.
                    let act = ActivityState {
                        last_attempt_complete_time: None,
                        cancel_requested: false,
                        pause_request_id: String::new(),
                        activity_reset: false,
                        reset_heartbeats: false,
                        started_identity: None,
                        worker_versioning: Default::default(),
                        retry_last_worker_identity: None,
                        activity_id: act_id.clone(),
                        activity_type: "activity-type".into(),
                        schedule_event_id: idx as i64 + 1,
                        task_queue: TaskQueueName("q".into()),
                        deployment: None,
                        build_id: None,
                        retired_input: Default::default(),
                        retired_header: Default::default(),
                        last_failure: None,
                        heartbeat_details: None,
                        attempt: 1,
                        retry_policy: None,
                        schedule_to_close_timeout: None,
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: None,
                        heartbeat_timeout: None,
                        scheduled_at: fixed_now(),
                        kept_retry_expiration: None,
                        current_attempt_scheduled_at:
                            Some(OffsetDateTime::UNIX_EPOCH),
                        started_at: None,
                        started_event_id: None,
                        pause_info: None,
                        stamp: 0,
                        priority: None,
                        last_heartbeat_at: None,
                    };
                    t.activity_ops
                        .push(ActivityOp::Upsert(act.clone()));
                    t.next_state
                        .activities
                        .insert(act_id.clone(), act);
                    t.dispatch_ops.push(
                        DispatchOp::EnqueueActivityTask {
                            queue,
                            activity_id: act_id.clone(),
                            schedule_event_id: idx as i64 + 1,
                            attempt: 1,
                            dispatch_revision: 0,
                            stamp: 0,
                            dispatch_at: OffsetDateTime::UNIX_EPOCH,
                            schedule_to_close_timeout: None,
                            schedule_to_start_timeout: None,
                            start_to_close_timeout: None,
                            heartbeat_timeout: None,
                            priority: None,
                        },
                    );
                    let result = store
                        .commit_transition(
                            run_key,
                            t,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        result,
                        CommitResult::Applied { .. }
                    ));
                    if computed_shard == shard_id {
                        expected_runs.push(run_key);
                    }
                }

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let result = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                prop_assert_eq!(
                    result.activity_tasks_republished,
                    0,
                );

                let page = store.list_activity_dispatch_home_page(shard_id, None, std::num::NonZeroU32::new(64).unwrap()).await.unwrap();
                let mut polled: Vec<_> = page.candidates.into_iter().map(|position| position.run_key).collect();
                polled.sort_by_key(|rk| rk.0);
                let mut expected_sorted =
                    expected_runs.clone();
                expected_sorted.sort_by_key(|rk| rk.0);
                prop_assert_eq!(polled, expected_sorted);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // Feature: task-queue-priority-fairness, Property 10
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn recovery_reconstructs_priority_and_logical_fences_without_policy_state(
            workflow_priority in prop::option::of(
                (0i32..100, "[a-z]{0,8}", 0.0f32..10.0).prop_map(
                    |(priority_key, fairness_key, fairness_weight)| Priority {
                        priority_key,
                        fairness_key,
                        fairness_weight,
                    },
                ),
            ),
            activity_priority in prop::option::of(
                (0i32..100, "[a-z]{0,8}", 0.0f32..10.0).prop_map(
                    |(priority_key, fairness_key, fairness_weight)| Priority {
                        priority_key,
                        fairness_key,
                        fairness_weight,
                    },
                ),
            ),
            logical_seq in 1u64..1_000,
            activity_stamp in 0u64..1_000,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::with_shard_count(1);
                let shard_id = ShardId(0);
                let namespace_id = NamespaceId::new();
                let run_key = RunKey::new();
                let mut transition = start_transition(run_key);
                transition.next_state.namespace_id = namespace_id;
                transition.next_state.priority = workflow_priority.clone();
                transition
                    .next_state
                    .pending_workflow_task
                    .as_mut()
                    .expect("fixture pending workflow task")
                    .logical_seq = LogicalTaskSeq(logical_seq);
                // The dispatch row's authoritative twin: a retry attempt with
                // its durable timing pair, as the preparation gate requires
                // (attempt >= 2 without both timestamps is an invariant
                // failure that blocks publication).
                let act = ActivityState {
                    last_attempt_complete_time: Some(
                        OffsetDateTime::UNIX_EPOCH - Duration::seconds(1),
                    ),
                    cancel_requested: false,
                    pause_request_id: String::new(),
                    activity_reset: false,
                    reset_heartbeats: false,
                    started_identity: None,
                    worker_versioning: Default::default(),
                    retry_last_worker_identity: None,
                    activity_id: "activity".into(),
                    activity_type: "activity-type".into(),
                    schedule_event_id: 7,
                    task_queue: TaskQueueName("q".into()),
                    deployment: None,
                    build_id: None,
                    retired_input: Default::default(),
                    retired_header: Default::default(),
                    last_failure: None,
                    heartbeat_details: None,
                    attempt: 2,
                    retry_policy: None,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    scheduled_at: OffsetDateTime::UNIX_EPOCH - Duration::seconds(2),
                    kept_retry_expiration: None,
                    current_attempt_scheduled_at: Some(OffsetDateTime::UNIX_EPOCH),
                    started_at: None,
                    started_event_id: None,
                    pause_info: None,
                    stamp: activity_stamp,
                    priority: activity_priority.clone(),
                    last_heartbeat_at: None,
                };
                transition.activity_ops.push(ActivityOp::Upsert(act.clone()));
                transition
                    .next_state
                    .activities
                    .insert("activity".into(), act);
                transition.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                    queue: QueueKey {
                        namespace_id,
                        task_queue: TaskQueueName("q".into()),
                        task_kind: TaskKind::Activity,
                        deployment: None,
                        build_id: None,
                    },
                    activity_id: "activity".into(),
                    schedule_event_id: 7,
                    attempt: 2,
                    dispatch_revision: 11,
                    stamp: activity_stamp,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: activity_priority.clone(),
                });
                store
                    .commit_transition(run_key, transition, WriteFence::Unfenced)
                    .await
                    .unwrap();

                let recover = || async {
                    let workflow_broker = InMemoryBroker::default();
                    let activity_broker = InMemoryActivityBroker::default();
                    let (lanes, lane_count) = make_lanes(&store);
                    recover_fixture(
                        shard_id,
                        &store,
                        &workflow_broker,
                        &lanes,
                        lane_count,
                        &WorkflowTimeoutTrackingState::default(),
                        &WftTimeoutTrackingState::default(),
                        &ActivityTrackingState::default(),
                        &NexusTimeoutTrackingState::default(),
                        &CompletionCallbackTrackingState::default(),
                        &sweep_retry_deps(&store, &activity_broker, 1),
                    )
                    .await
                    .unwrap();
                    let page = store.list_workflow_dispatch_page(&tokeira_storage::WorkflowDiscoveryRange {
                        namespace_id, queue_name: TaskQueueName("q".into()), routing: tokeira_storage::WorkflowDispatchRouting::Live,
                    }, None, std::num::NonZeroU32::new(64).unwrap()).await.unwrap();
                    let source = crate::discovery::WorkflowSource { repo: Arc::new(store.clone()), registry: Arc::new(RwLock::new(None)) };
                    let (workflow, _) = source.resolve(&page.candidates[0]).await.unwrap().unwrap();
                    let page = store.list_activity_dispatch_page(&tokeira_storage::ActivityDiscoveryRange {
                        namespace_id, queue_name: TaskQueueName("q".into()),
                    }, OffsetDateTime::now_utc(), None, std::num::NonZeroU32::new(64).unwrap()).await.unwrap();
                    let activity = page.candidates.into_iter().next().unwrap().row.unwrap().task();
                    (workflow, activity)
                };

                let (first_workflow, first_activity) = recover().await;
                let (second_workflow, second_activity) = recover().await;
                prop_assert_eq!(first_workflow.logical_seq, LogicalTaskSeq(logical_seq));
                prop_assert_eq!(&first_workflow.priority, &workflow_priority);
                prop_assert_eq!(first_activity.stamp, activity_stamp);
                let expected_activity_priority = match (&workflow_priority, &activity_priority) {
                    (None, None) => None,
                    (parent, child) => {
                        let empty = Priority { priority_key: 0, fairness_key: String::new(), fairness_weight: 0.0 };
                        let parent = parent.clone().unwrap_or_else(|| empty.clone());
                        let child = child.clone().unwrap_or(empty);
                        Some(Priority {
                            priority_key: if child.priority_key != 0 { child.priority_key } else { parent.priority_key },
                            fairness_key: if !child.fairness_key.is_empty() { child.fairness_key } else { parent.fairness_key },
                            fairness_weight: if child.fairness_weight != 0.0 { child.fairness_weight } else { parent.fairness_weight },
                        })
                    }
                };
                prop_assert_eq!(&first_activity.priority, &expected_activity_priority);
                prop_assert_eq!(second_workflow.logical_seq, first_workflow.logical_seq);
                prop_assert_eq!(second_workflow.priority, first_workflow.priority);
                prop_assert_eq!(second_activity.activity_id, first_activity.activity_id);
                prop_assert_eq!(second_activity.attempt, first_activity.attempt);
                prop_assert_eq!(second_activity.stamp, first_activity.stamp);
                prop_assert_eq!(second_activity.priority, first_activity.priority);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 7: Due timer sweep completeness ────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 6.1, 6.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn due_timer_sweep_completeness(
            run_count in 1usize..4,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 4u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let mut expected_count = 0usize;

                for idx in 0..run_count {
                    let run_key = RunKey::new();
                    let mut t = start_transition(run_key);
                    t.next_state.workflow_id =
                        WorkflowId(format!("wf-{idx}"));
                    let computed_shard = tokeira_types::execution_home_bundle(
                        t.next_state.namespace_id.0.as_bytes(), t.next_state.workflow_id.0.as_bytes(), shard_count);
                    let timer_id = format!("tmr-{idx}");
                    let tmr = TimerState {
                        timer_id: timer_id.clone(),
                        started_event_id: 11,
                        fire_at: fixed_now(),
                    };
                    t.timer_ops.push(TimerOp::Upsert(
                        tmr.clone(),
                    ));
                    t.next_state
                        .timers
                        .insert(timer_id, tmr);
                    let result = store
                        .commit_transition(
                            run_key,
                            t,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        result,
                        CommitResult::Applied { .. }
                    ));
                    if computed_shard == shard_id {
                        expected_count += 1;
                    }
                }

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let result = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                prop_assert_eq!(
                    result.due_timers_injected,
                    expected_count,
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 8: cold recovery safely falls back without
    //    mutating durable sticky affinity ─────────────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 7.1, 7.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn cold_recovery_retains_overdue_sticky_intent_until_timeout(
            _seed in 0u32..100,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 1u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let ns = NamespaceId::new();
                let run_key = RunKey::new();

                let mut t = start_transition(run_key);
                t.next_state.namespace_id = ns;
                let far_past =
                    fixed_now() - Duration::seconds(1);
                t.next_state.sticky = Some(
                    tokeira_types::StickyAffinity {
                        sticky_queue: TaskQueueName("sticky".into()),
                        schedule_to_start_timeout: Duration::seconds(5),
                        worker_identity: WorkerIdentity(
                            "old-worker".into(),
                        ),
                    },
                );
                t.next_state
                    .pending_workflow_task
                    .as_mut()
                    .expect("start transition has pending workflow task")
                    .schedule_to_start_deadline = Some(far_past);
                let result = store
                    .commit_transition(
                        run_key,
                        t,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    CommitResult::Applied { .. }
                ));

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let result = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                prop_assert_eq!(result.workflow_tasks_republished, 0);
                let entries = wfts.snapshot();
                prop_assert_eq!(entries.len(), 1);
                prop_assert_eq!(entries[0].started_at, far_past);
                prop_assert_eq!(entries[0].kind, WftTimeoutKind::ScheduleToStart);
                prop_assert_eq!(store.list_workflow_dispatch_for_home(shard_id, None, std::num::NonZeroU32::new(64).unwrap()).await.unwrap(), vec![run_key]);
                let LoadedRun::Existing(stored) = store.load_run(run_key).await.unwrap() else {
                    unreachable!("committed run exists");
                };
                prop_assert!(stored.sticky.is_some());
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 9: Activity tracking reconstruction
    //    fidelity ────────────────────────────────────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 8.1, 8.2, 8.3, 8.6**
    // Feature: activity-heartbeat-time, Property 8: The Sweep restores the time
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn activity_tracking_reconstruction_fidelity(
            heartbeat_offset in proptest::option::of(-10_000_000_000i64..10_000_000_000),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 1u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let run_key = RunKey::new();

                let mut t = start_transition(run_key);
                let act = ActivityState {
                    last_attempt_complete_time: None,
                    cancel_requested: false,
                    pause_request_id: String::new(),
                    activity_reset: false,
                    reset_heartbeats: false,
                    started_identity: None,
                    worker_versioning: Default::default(),
                    retry_last_worker_identity: None,
                    activity_id: "act-1".into(),
                    activity_type: "activity-type".into(),
                    schedule_event_id: 7,
                    task_queue: TaskQueueName("q".into()),
                    deployment: None,
                    build_id: None,
                    retired_input: Default::default(),
                    retired_header: Default::default(),
                    last_failure: None,
                    heartbeat_details: None,
                    attempt: 2,
                    retry_policy: None,
                    schedule_to_close_timeout: Some(
                        Duration::seconds(30),
                    ),
                    schedule_to_start_timeout: Some(
                        Duration::seconds(10),
                    ),
                    start_to_close_timeout: Some(
                        Duration::seconds(20),
                    ),
                    heartbeat_timeout: Some(
                        Duration::seconds(5),
                    ),
                    scheduled_at: fixed_now(),
                    kept_retry_expiration: None,
                    current_attempt_scheduled_at: None,
                    started_at: Some(
                        fixed_now()
                            + Duration::seconds(2),
                    ),
                    started_event_id: Some(8),
                    pause_info: None,
                    stamp: 0,
                    priority: None,
                    // Any stored time, before or after the attempt's start.
                    last_heartbeat_at: heartbeat_offset.map(|offset| {
                        fixed_now() + Duration::nanoseconds(offset)
                    }),
                };
                t.activity_ops.push(ActivityOp::Upsert(
                    act.clone(),
                ));
                t.next_state.activities.insert(
                    "act-1".into(),
                    act.clone(),
                );
                let result = store
                    .commit_transition(
                        run_key,
                        t,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    CommitResult::Applied { .. }
                ));

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let _ = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                let entries = ats.snapshot();
                prop_assert_eq!(entries.len(), 1);
                let entry = &entries[0];
                prop_assert_eq!(
                    entry.original_scheduled_at,
                    act.scheduled_at,
                );
                // No current-attempt anchor on this fixture: schedule-to-start
                // falls back to the original schedule.
                prop_assert_eq!(
                    entry.last_dispatched_at,
                    act.scheduled_at,
                );
                prop_assert_eq!(
                    entry.started_at,
                    act.started_at,
                );
                prop_assert_eq!(
                    entry.last_heartbeat_at,
                    act.last_heartbeat_at,
                );
                prop_assert_eq!(
                    entry.cancel_requested,
                    false,
                );
                prop_assert_eq!(
                    entry.shard_id,
                    shard_id,
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    #[tokio::test]
    async fn takeover_times_out_only_activities_that_stopped_heartbeating() {
        // After a takeover the heartbeat deadline runs from the stored last
        // heartbeat (activity-heartbeat-time, Requirements 5.1 and 5.3). Each
        // attempt started an hour ago with a 10s heartbeat timeout: the one
        // that heartbeated 2s ago keeps running, while the one silent for a
        // minute and the one that never heartbeated time out and retry.
        let store = InMemoryStore::with_shard_count(1);
        let shard_id = ShardId(0);
        let now = OffsetDateTime::now_utc();
        let started_at = now - Duration::hours(1);
        let mut runs = Vec::new();
        for last_heartbeat_at in [
            Some(now - Duration::seconds(2)),
            Some(now - Duration::seconds(60)),
            None,
        ] {
            let run_key = RunKey::new();
            let mut t = start_transition(run_key);
            let act = ActivityState {
                last_attempt_complete_time: None,
                cancel_requested: false,
                pause_request_id: String::new(),
                activity_reset: false,
                reset_heartbeats: false,
                started_identity: None,
                worker_versioning: Default::default(),
                retry_last_worker_identity: None,
                activity_id: "act-1".into(),
                activity_type: "activity-type".into(),
                schedule_event_id: 7,
                task_queue: TaskQueueName("q".into()),
                deployment: None,
                build_id: None,
                retired_input: Default::default(),
                retired_header: Default::default(),
                last_failure: None,
                heartbeat_details: None,
                attempt: 1,
                retry_policy: Some(tokeira_types::RetryPolicy {
                    initial_interval: Duration::seconds(1),
                    backoff_coefficient: 2.0,
                    maximum_interval: None,
                    maximum_attempts: 0,
                    non_retryable_error_types: Vec::new(),
                }),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: Some(Duration::hours(2)),
                heartbeat_timeout: Some(Duration::seconds(10)),
                scheduled_at: started_at - Duration::seconds(1),
                kept_retry_expiration: None,
                current_attempt_scheduled_at: Some(started_at - Duration::seconds(1)),
                started_at: Some(started_at),
                started_event_id: Some(8),
                pause_info: None,
                stamp: 0,
                priority: None,
                last_heartbeat_at,
            };
            t.activity_ops.push(ActivityOp::Upsert(act.clone()));
            t.next_state.activities.insert("act-1".into(), act);
            store
                .commit_transition(run_key, t, WriteFence::Unfenced)
                .await
                .unwrap();
            runs.push(run_key);
        }

        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let deps = sweep_retry_deps(&store, &activity_broker, 1);
        recover_fixture(
            shard_id,
            &store,
            &broker,
            &lanes,
            lane_count,
            &WorkflowTimeoutTrackingState::default(),
            &WftTimeoutTrackingState::default(),
            &deps.tracking,
            &NexusTimeoutTrackingState::default(),
            &CompletionCallbackTrackingState::default(),
            &deps,
        )
        .await
        .unwrap();
        crate::activity_timeout::scan_activity_timeouts_once(
            &deps,
            None,
            &lanes,
            lane_count,
            &crate::activity_timeout::ActivityTimeoutScannerConfig::default(),
        )
        .await;

        let mut attempts = Vec::new();
        for run_key in runs {
            let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
                panic!("seeded run should exist");
            };
            attempts.push(state.activities["act-1"].attempt);
        }
        assert_eq!(attempts, vec![1, 2, 2]);
    }

    #[tokio::test]
    async fn recovered_retry_tracking_anchors_schedule_to_start_at_current_attempt() {
        // Retries advance the attempt's schedule time without changing
        // the original deadline (service/history/workflow/activity.go:66-82 and
        // service/history/workflow/timer_sequence.go:312-323,343-355 @ v1.32.0).
        let store = InMemoryStore::with_shard_count(1);
        let shard_id = ShardId(0);
        let run_key = RunKey::new();
        let mut t = start_transition(run_key);
        let original = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let retry_dispatch = original + Duration::seconds(45);
        let act = ActivityState {
            last_attempt_complete_time: Some(retry_dispatch - Duration::seconds(5)),
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "act-retry".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
            task_queue: TaskQueueName("q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 2,
            retry_policy: None,
            schedule_to_close_timeout: Some(Duration::minutes(10)),
            schedule_to_start_timeout: Some(Duration::seconds(30)),
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            scheduled_at: original,
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(retry_dispatch),
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 1,
            priority: None,
            last_heartbeat_at: None,
        };
        t.activity_ops.push(ActivityOp::Upsert(act.clone()));
        t.next_state
            .activities
            .insert(act.activity_id.clone(), act.clone());
        store
            .commit_transition(run_key, t, WriteFence::Unfenced)
            .await
            .unwrap();

        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let ats = ActivityTrackingState::default();
        let _ = recover_fixture(
            shard_id,
            &store,
            &broker,
            &lanes,
            lane_count,
            &WorkflowTimeoutTrackingState::default(),
            &WftTimeoutTrackingState::default(),
            &ats,
            &NexusTimeoutTrackingState::default(),
            &CompletionCallbackTrackingState::default(),
            &sweep_retry_deps(&store, &activity_broker, 1),
        )
        .await
        .unwrap();

        let entries = ats.snapshot();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].original_scheduled_at, original);
        assert_eq!(entries[0].last_dispatched_at, retry_dispatch);
    }

    // ── Property 10: Workflow timeout tracking
    //    reconstruction fidelity ─────────────────────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 9.1, 9.2, 9.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn workflow_timeout_tracking_reconstruction(
            _seed in 0u32..100,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 1u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let run_key = RunKey::new();

                let mut t = start_transition(run_key);
                t.next_state.workflow_execution_timeout =
                    Some(Duration::minutes(5));
                t.next_state.workflow_run_timeout =
                    Some(Duration::minutes(10));
                t.next_state.started_at = fixed_now();
                t.next_state.first_run_started_at =
                    Some(
                        fixed_now()
                            - Duration::minutes(1),
                    );
                let result = store
                    .commit_transition(
                        run_key,
                        t,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    CommitResult::Applied { .. }
                ));

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let _ = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                let entries = wts.snapshot();
                prop_assert_eq!(entries.len(), 1);
                let entry = &entries[0];
                prop_assert_eq!(
                    entry.workflow_execution_timeout,
                    Some(Duration::minutes(5)),
                );
                prop_assert_eq!(
                    entry.workflow_run_timeout,
                    Some(Duration::minutes(10)),
                );
                prop_assert_eq!(
                    entry.started_at,
                    fixed_now(),
                );
                prop_assert_eq!(
                    entry.first_run_started_at,
                    Some(
                        fixed_now()
                            - Duration::minutes(1)
                    ),
                );
                prop_assert_eq!(
                    entry.shard_id,
                    shard_id,
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 11: Nexus timeout tracking
    //    reconstruction fidelity ─────────────────────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 10.1, 10.2, 10.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn nexus_timeout_tracking_reconstruction(
            _seed in 0u32..100,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 1u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let shard_id = ShardId(0);
                let run_key = RunKey::new();

                let mut t = start_transition(run_key);
                let nexus_op = PendingNexusOperation {
                    delivery_stopped: false,
                    operation_id: "nop-1".into(),
                    scheduled_event_id: 42,
                    endpoint: "ep".into(),
                    service: "svc".into(),
                    operation: "op".into(),
                    schedule_to_close_timeout: Some(
                        Duration::minutes(3),
                    ),
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    scheduled_at: fixed_now(),
                    started: false,
                    started_at: None,
                    attempt: 0,
                    last_attempt_complete_time: None,
                    last_attempt_failure: None,
                    next_attempt_at: None,
                    operation_token: String::new(),
                    input: Default::default(),
                    cancellation: None,
                };
                t.next_state
                    .pending_nexus_operations
                    .insert(
                        "nop-1".into(),
                        nexus_op.clone(),
                    );
                let result = store
                    .commit_transition(
                        run_key,
                        t,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    CommitResult::Applied { .. }
                ));

                let broker = InMemoryBroker::default();
                let activity_broker =
                    InMemoryActivityBroker::default();
                let (lanes, lane_count) =
                    make_lanes(&store);
                let wts =
                    WorkflowTimeoutTrackingState::default();
                let wfts =
                    WftTimeoutTrackingState::default();
                let ats = ActivityTrackingState::default();
                let nts =
                    NexusTimeoutTrackingState::default();

                let _ = recover_fixture(
                    shard_id,
                    &store,
                    &broker,
                    &lanes,
                    lane_count,
                    &wts,
                    &wfts,
                    &ats,
                    &nts,
                    &CompletionCallbackTrackingState::default(),
                    &sweep_retry_deps(&store, &activity_broker, shard_count),
                )
                .await
                .unwrap();

                let entries = nts.snapshot();
                prop_assert_eq!(entries.len(), 1);
                let entry = &entries[0];
                prop_assert_eq!(
                    &entry.operation_id,
                    "nop-1",
                );
                prop_assert_eq!(
                    entry.scheduled_at,
                    fixed_now(),
                );
                prop_assert_eq!(
                    entry.shard_id,
                    shard_id,
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 18: Timer scanner shard scoping ────
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 12.1**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn timer_scanner_shard_scoping(
            run_count in 2usize..6,
        ) {
            use crate::scanner::{
                TimerScannerConfig,
                scan_due_timers_once_for_shard,
            };
            use std::sync::Mutex;

            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count = 4u32;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let target_shard = ShardId(0);
                let mut expected_count = 0usize;

                for idx in 0..run_count {
                    let run_key = RunKey::new();
                    let mut t = start_transition(run_key);
                    t.next_state.workflow_id =
                        WorkflowId(format!("wf-{idx}"));
                    let computed_shard = tokeira_types::execution_home_bundle(
                        t.next_state.namespace_id.0.as_bytes(), t.next_state.workflow_id.0.as_bytes(), shard_count);
                    let timer_id =
                        format!("tmr-{idx}");
                    let tmr = TimerState {
                        timer_id: timer_id.clone(),
                        started_event_id: 11,
                        fire_at: fixed_now(),
                    };
                    t.timer_ops.push(TimerOp::Upsert(
                        tmr.clone(),
                    ));
                    t.next_state
                        .timers
                        .insert(timer_id, tmr);
                    let result = store
                        .commit_transition(
                            run_key,
                            t,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        result,
                        CommitResult::Applied { .. }
                    ));
                    if computed_shard == target_shard {
                        expected_count += 1;
                    }
                }

                let submitted = Arc::new(
                    Mutex::new(Vec::new()),
                );
                let submitted_clone =
                    submitted.clone();
                let config = TimerScannerConfig {
                    scan_interval:
                        std::time::Duration::from_millis(
                            100,
                        ),
                    max_timers_per_scan: 100,
                };

                scan_due_timers_once_for_shard(
                    &store,
                    target_shard,
                    &config,
                    OffsetDateTime::now_utc(),
                    |due, _fired_at| {
                        let submitted =
                            submitted_clone.clone();
                        async move {
                            submitted
                                .lock()
                                .expect("submitted lock poisoned")
                                .push(due.run_key);
                            Ok(())
                        }
                    },
                )
                .await;

                let submitted =
                    submitted.lock().expect("submitted lock poisoned");
                prop_assert_eq!(
                    submitted.len(),
                    expected_count,
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    async fn commit(store: &InMemoryStore, run_key: RunKey, transition: Transition) {
        let result = store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));
    }

    /// Commit a running run whose state and timer row both hold `timer_id`,
    /// due at `fixed_now()`.
    async fn commit_run_with_due_timer(store: &InMemoryStore, timer_id: &str) -> RunKey {
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        let timer = TimerState {
            timer_id: timer_id.to_string(),
            started_event_id: 11,
            fire_at: fixed_now(),
        };
        transition.timer_ops.push(TimerOp::Upsert(timer.clone()));
        transition
            .next_state
            .timers
            .insert(timer_id.to_string(), timer);
        commit(store, run_key, transition).await;
        run_key
    }

    /// Commit a running run with one unstarted activity whose dispatch row is
    /// due, on queue `q` of namespace `ns`.
    async fn commit_run_with_due_activity(store: &InMemoryStore, ns: NamespaceId) -> RunKey {
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition.next_state.namespace_id = ns;
        transition.next_state.workflow_id = WorkflowId(format!("wf-{}", run_key.0));
        let activity = ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "act".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 5,
            task_queue: TaskQueueName("q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 1,
            retry_policy: None,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            scheduled_at: fixed_now(),
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(OffsetDateTime::UNIX_EPOCH),
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 0,
            priority: None,
            last_heartbeat_at: None,
        };
        transition
            .activity_ops
            .push(ActivityOp::Upsert(activity.clone()));
        transition
            .next_state
            .activities
            .insert("act".into(), activity);
        transition
            .dispatch_ops
            .push(DispatchOp::EnqueueActivityTask {
                queue: QueueKey {
                    namespace_id: ns,
                    task_queue: TaskQueueName("q".into()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                },
                activity_id: "act".into(),
                schedule_event_id: 5,
                attempt: 1,
                dispatch_revision: 0,
                stamp: 0,
                dispatch_at: OffsetDateTime::UNIX_EPOCH,
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                priority: None,
            });
        commit(store, run_key, transition).await;
        run_key
    }

    /// The sweep elapses a due workflow start delay. Fired as a user timer it
    /// would record a `TimerFired` for a timer the workflow never started.
    #[tokio::test]
    async fn sweep_elapses_a_due_start_delay() {
        let store = InMemoryStore::with_shard_count(1);
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        // A delayed start schedules no workflow task until the delay elapses.
        transition.next_state.pending_workflow_task = None;
        let delay = TimerState {
            timer_id: tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID.to_string(),
            started_event_id: 0,
            fire_at: fixed_now(),
        };
        transition.timer_ops.push(TimerOp::Upsert(delay.clone()));
        transition
            .next_state
            .timers
            .insert(delay.timer_id.clone(), delay);
        commit(&store, run_key, transition).await;
        let (lanes, lane_count) = make_lanes(&store);

        let pass = fire_due_timers(
            ShardId(0),
            &store,
            &lanes,
            lane_count,
            fixed_now(),
            DUE_TIMER_PAGE,
        )
        .await
        .unwrap();

        assert_eq!(pass.submitted, 1);
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("run should exist");
        };
        assert!(state.timers.is_empty());
        assert!(state.pending_workflow_task.is_some());
        let history = store.read_history_to_end(run_key, 0).await.unwrap();
        assert!(!history.is_empty());
        assert!(!history.iter().any(|event| matches!(
            event.kind,
            tokeira_kernel::HistoryEventKind::TimerFired { .. }
        )));
    }

    /// One rejected row never stops the sweep: the row of a closed run is
    /// deleted, a row the kernel rejects for another reason is left for the
    /// timer scanner, and the other due timers still fire.
    #[tokio::test]
    async fn sweep_survives_timer_rows_the_kernel_rejects() {
        let store = InMemoryStore::with_shard_count(1);
        let live = commit_run_with_due_timer(&store, "live").await;

        // A closed run whose timer row an earlier release left behind.
        let closed = commit_run_with_due_timer(&store, "left-behind").await;
        let mut close = start_transition(closed);
        close.expected_seq = TransitionSeq(1);
        close.next_state.transition_seq = TransitionSeq(2);
        close.next_state.status = ExecutionStatus::Completed;
        close.next_state.closed_at = Some(fixed_now());
        close.next_state.pending_workflow_task = None;
        commit(&store, closed, close).await;

        // An open run whose state no longer holds the timer its row names.
        let unknown = RunKey::new();
        let mut transition = start_transition(unknown);
        transition.timer_ops.push(TimerOp::Upsert(TimerState {
            timer_id: "unknown".into(),
            started_event_id: 11,
            fire_at: fixed_now(),
        }));
        commit(&store, unknown, transition).await;

        let broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let (lanes, lane_count) = make_lanes(&store);
        let result = recover_fixture(
            ShardId(0),
            &store,
            &broker,
            &lanes,
            lane_count,
            &WorkflowTimeoutTrackingState::default(),
            &WftTimeoutTrackingState::default(),
            &ActivityTrackingState::default(),
            &NexusTimeoutTrackingState::default(),
            &CompletionCallbackTrackingState::default(),
            &sweep_retry_deps(&store, &activity_broker, 1),
        )
        .await
        .unwrap();

        assert_eq!(result.due_timers_injected, 1);
        assert_eq!(result.stale_timer_rows_deleted, 1);
        let LoadedRun::Existing(state) = store.load_run(live).await.unwrap() else {
            panic!("run should exist");
        };
        assert!(state.timers.is_empty());
        let remaining = store
            .list_due_timers_for_shard(ShardId(0), fixed_now(), None, 10)
            .await
            .unwrap()
            .found;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].run_key, unknown);
    }

    /// The sweep reads due timers a page at a time and fires every one.
    #[tokio::test]
    async fn sweep_pages_through_due_timers() {
        let store = InMemoryStore::with_shard_count(1);
        for index in 0..5 {
            commit_run_with_due_timer(&store, &format!("timer-{index}")).await;
        }
        let (lanes, lane_count) = make_lanes(&store);

        let pass = fire_due_timers(ShardId(0), &store, &lanes, lane_count, fixed_now(), 2)
            .await
            .unwrap();

        assert_eq!(pass.submitted, 5);
        assert!(
            store
                .list_due_timers_for_shard(ShardId(0), fixed_now(), None, 10)
                .await
                .unwrap()
                .found
                .is_empty()
        );
    }

    /// Canonical queue traversal remains complete after recovery no longer publishes.
    #[tokio::test]
    async fn activity_discovery_pages_after_recovery() {
        let store = InMemoryStore::with_shard_count(1);
        let ns = NamespaceId::new();
        let mut runs = Vec::new();
        for _ in 0..5 {
            runs.push(commit_run_with_due_activity(&store, ns).await);
        }
        let range = tokeira_storage::ActivityDiscoveryRange {
            namespace_id: ns,
            queue_name: TaskQueueName("q".into()),
        };
        let mut after = None;
        let mut found = Vec::new();
        loop {
            let page = store
                .list_activity_dispatch_page(
                    &range,
                    fixed_now(),
                    after,
                    std::num::NonZeroU32::new(2).unwrap(),
                )
                .await
                .unwrap();
            found.extend(
                page.candidates
                    .into_iter()
                    .map(|candidate| candidate.row.unwrap().incarnation.run_key),
            );
            if page.exhausted {
                break;
            }
            after = page.last_examined;
        }
        found.sort();
        runs.sort();
        assert_eq!(found, runs);
    }
}
