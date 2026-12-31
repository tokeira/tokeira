//! Background timer scanner and lane-routing helpers.
//!
//! Two responsibilities live here. First, the background timer scanner:
//! looks ahead in *durable* storage and wakes at the next deadline to submit a
//! `TimerDue` command to the owning lane. The scanner holds no authoritative
//! state of its own — storage is the source of truth for which timers are due —
//! so a later look recovers a missed notification and duplicated delivery is safe after
//! crash or failover. A due row whose run has closed or no longer exists can
//! never fire, so the scanner deletes it rather than resubmit it on every pass
//! at the front of the shard's oldest-first batch. A page of due timers is
//! submitted to its lanes concurrently, each lane's share in fire order
//! (`submit_due_page`). Each shard is looked at by itself, and one without a due
//! timer rests ([`LookTimes`]). That is safe in a fleet as well, because only the
//! shard's owner writes its timers. Second, the deterministic run-to-lane routing
//! (`lane_index_for_run_key`, `pick_lane_for_run_key`) used by every command
//! submission path in the runtime, not just timers.
//!
//! Routing invariant: every command for a given `run_key` must land on the same
//! lane, because a lane serializes each run's commands and that serialization
//! is what keeps per-run transitions ordered. The mapping is a pure
//! function of the run key, so all producers (poll handlers, sweepers, the
//! timeout scanners) agree on the lane without coordination.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{Hint, HintGate, Rediscovery, ResourceKey};

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::pin,
    sync::{Arc, Mutex, RwLock},
    task::Poll,
};

use anyhow::Result;
use time::OffsetDateTime;
use tokeira_clock::{Clock, look_times::LookTimes};
use tokeira_kernel::{
    Command, Reject, TimerDueRequest, WORKFLOW_START_DELAY_TIMER_ID,
    WorkflowStartDelayElapsedRequest, WorkflowState,
};
use tokeira_observability::{BackgroundLoopLabel, LoopPart};
use tokeira_storage::{DueTimer, PublicationResult, RunRepository, StaleTimer};
use tokeira_types::{RunKey, ShardId, dsql_spread_uuid};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    deadline_wake::DeadlineWake,
    lane::{KernelRejected, LaneHandle},
    metrics as runtime_metrics,
    shard::{ShardAcquisition, ShardOwner},
};

/// How far apart the looks at a shard with due timers are, unless a timer comes due sooner.
const PACE: std::time::Duration = std::time::Duration::from_millis(200);
/// How often a timer is announced while the commit that writes it isn't answered. The store
/// tells the other loops of such a commit as often. A timer that is due by the time it can be
/// read is then found within that time. A shard that never rests takes up to [`PACE`].
const ANNOUNCED_EVERY: std::time::Duration = std::time::Duration::from_millis(100);

/// Configuration knobs for the background timer scanner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerScannerConfig {
    /// How far apart the passes over a shard with due timers are. A look also reads the
    /// timers that come due within this time, and fires each of them when it is due.
    pub scan_interval: tokio::time::Duration,
    /// Maximum timers loaded from storage per look at a shard.
    pub max_timers_per_scan: usize,
}

impl Default for TimerScannerConfig {
    fn default() -> Self {
        Self {
            scan_interval: PACE,
            max_timers_per_scan: 100,
        }
    }
}

// Shard-scoped routing is retained for sweep enumeration and regression tests;
// all command submission paths route by RunKey through `lane_index_for_run_key`.
#[allow(dead_code)]
pub(crate) fn lane_index_for(shard_id: ShardId, lane_count: usize) -> usize {
    (shard_id.0 as usize) % lane_count.max(1)
}

// Route by run key, not shard, so a run always maps to one lane regardless of how
// shards are distributed across lanes. `dsql_spread_uuid` first diffuses the key
// so adjacent run keys do not collide onto the same lane under the modulo.
pub(crate) fn lane_index_for_run_key(run_key: RunKey, lane_count: usize) -> usize {
    let lane_key = dsql_spread_uuid(&[b"lane", run_key.0.as_bytes()]);
    (lane_key.as_u128() as usize) % lane_count.max(1)
}

pub(crate) fn pick_lane_for_run_key(
    lanes: &[LaneHandle],
    lane_count: usize,
    run_key: RunKey,
) -> &LaneHandle {
    debug_assert!(!lanes.is_empty());
    debug_assert_eq!(lanes.len(), lane_count.max(1));
    &lanes[lane_index_for_run_key(run_key, lane_count.max(1)) % lanes.len()]
}

/// The command that fires `due`: the workflow start delay elapses through
/// `WorkflowStartDelayElapsed`, every other timer through `TimerDue`.
///
/// v1.32.0 keeps the two apart: the start delay is a workflow backoff timer
/// that schedules the first workflow task (`executeWorkflowBackoffTimerTask`),
/// a user timer fires through `executeUserTimerTimeoutTask`
/// (timer_queue_active_task_executor.go:142, 467 @ v1.32.0). A `TimerDue` for
/// the start delay would record a `TimerFired` for a timer no workflow started.
pub(crate) fn command_for_due_timer(due: DueTimer, fired_at: OffsetDateTime) -> Command {
    if due.timer_id == WORKFLOW_START_DELAY_TIMER_ID {
        Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest { fired_at })
    } else {
        Command::TimerDue(TimerDueRequest {
            timer_id: due.timer_id,
            fired_at,
        })
    }
}

/// Why the kernel rejected a due timer, when its run has closed or doesn't
/// exist.
///
/// Such a timer can never fire. v1.32.0 discards the task when it runs: the
/// timer executor answers `ErrWorkflowExecutionNotFound` or
/// `ErrWorkflowCompleted`, both NotFound
/// (timer_queue_active_task_executor.go:159-162, 183-186 @ v1.32.0), and the
/// queue completes a NotFound task instead of retrying it
/// (queues/executable.go:443 @ v1.32.0). A missing run may be a reset's
/// successor still being materialized, whose timer rows precede its state
/// (`bounded-bulk-writes`), so storage keeps those rows.
fn rejected_because_run_is_gone(error: &anyhow::Error) -> Option<StaleTimer> {
    error
        .downcast_ref::<KernelRejected>()
        .and_then(|rejected| match rejected.0 {
            Reject::RunClosed(_) => Some(StaleTimer::RunClosed),
            Reject::MissingRun => Some(StaleTimer::RunMissing),
            _ => None,
        })
}

/// Settle a due timer whose submission failed, as every pass over due timers
/// does.
///
/// A rejection because the run has closed or is gone deletes the row if it is
/// still the row that was read, since that timer can never fire. Any other
/// rejection or failure is logged and the row stays for a later pass. Returns
/// whether a row was deleted.
pub(crate) async fn settle_failed_due_timer<R>(
    repo: &R,
    shard_id: Option<ShardId>,
    due: &DueTimer,
    error: &anyhow::Error,
) -> bool
where
    R: RunRepository + ?Sized,
{
    if let Some(reason) = rejected_because_run_is_gone(error) {
        return delete_stale_due_timer(repo, due, reason).await;
    }
    if error.to_string().contains("kernel rejected") {
        tracing::debug!(
            ?error,
            ?shard_id,
            run_key = ?due.run_key,
            timer_id = due.timer_id,
            "due timer rejected by kernel"
        );
    } else {
        tracing::warn!(
            ?error,
            ?shard_id,
            run_key = ?due.run_key,
            timer_id = due.timer_id,
            "failed to submit due timer"
        );
    }
    false
}

/// Delete the row of a due timer whose run is gone, if it is still the row
/// the scan read. Returns whether a row was deleted.
async fn delete_stale_due_timer<R>(repo: &R, due: &DueTimer, reason: StaleTimer) -> bool
where
    R: RunRepository + ?Sized,
{
    match repo.delete_due_timer_if_matches(due, reason).await {
        Ok(deleted) => deleted,
        Err(error) => {
            tracing::warn!(
                ?error,
                run_key = ?due.run_key,
                timer_id = due.timer_id,
                "timer scanner failed to delete a due timer of a closed run"
            );
            false
        }
    }
}

/// The identity a failed submission is remembered by until the shard's next pass.
type FailedTimer = (OffsetDateTime, RunKey, String);

/// What submitting one page of due timers left to the caller.
#[derive(Debug, Default)]
struct DuePage {
    failed: Vec<FailedTimer>,
    deleted: usize,
}

/// Submit one page of due timers: different lanes concurrently, each lane's
/// share in page order.
///
/// Rows are grouped by `lane_index_for_run_key`, the routing every submit path
/// uses, so each group holds exactly the rows whose commands land on one lane.
/// Groups proceed concurrently, so an idle lane does not wait behind another
/// lane's commit. Within a group each submission awaits its reply before the
/// next one starts. Submitting a group's whole share at once would occupy more
/// of the lane's 1,024-command budget (`LANE_BUDGET`) that worker completions
/// and polls share, and it would hand the lane a run's later timer before the
/// earlier one had been settled. Awaiting keeps one run's timers in fire
/// order, keeps the scanner to at most one queued command per lane, and
/// bounds the work in flight by the lane count and the page size, the two
/// limits that already exist.
/// What it gives up is same-run coalescing in the lane, which a page of
/// distinct runs' timers would rarely reach.
///
/// `admit` runs just before each submission; once it answers `false` (the
/// shard's acquisition was lost, or the scanner is stopping) every group stops,
/// so nothing more is submitted. Each row belongs to exactly one group and each
/// group visits a row once, so a timer is submitted at most once however the
/// replies interleave. A failed submission is settled in its group before that
/// lane's next submission and is reported in `failed`.
async fn submit_due_page<R, A, F, Fut>(
    repo: &R,
    shard_id: Option<ShardId>,
    rows: Vec<DueTimer>,
    lane_count: usize,
    fired_at: OffsetDateTime,
    admit: A,
    submit: &F,
) -> DuePage
where
    R: RunRepository + ?Sized,
    A: Fn() -> bool,
    F: Fn(DueTimer, OffsetDateTime) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut groups = BTreeMap::<usize, Vec<DueTimer>>::new();
    for due in rows {
        groups
            .entry(lane_index_for_run_key(due.run_key, lane_count))
            .or_default()
            .push(due);
    }
    let admit = &admit;
    let mut lanes: Vec<_> = groups
        .into_values()
        .map(|rows| {
            Box::pin(async move {
                let mut page = DuePage::default();
                for due in rows {
                    if !admit() {
                        break;
                    }
                    if let Err(error) = submit(due.clone(), fired_at).await {
                        page.deleted += usize::from(
                            settle_failed_due_timer(repo, shard_id, &due, &error).await,
                        );
                        page.failed.push((due.fire_at, due.run_key, due.timer_id));
                    }
                }
                page
            })
        })
        .collect();
    // The groups share this task rather than spawning: the submit closure may
    // borrow from its caller, and the work is waiting on lane replies, not
    // computing. Polling every unfinished group on each wake costs at most one
    // poll per lane.
    let mut page = DuePage::default();
    std::future::poll_fn(|cx| {
        lanes.retain_mut(|lane| match lane.as_mut().poll(cx) {
            Poll::Ready(done) => {
                page.failed.extend(done.failed);
                page.deleted += done.deleted;
                false
            }
            Poll::Pending => true,
        });
        if lanes.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    page
}

// These helpers have no lanes to route to. One group submits their page in
// order through the same path, settlement and failure accounting as the
// scanner.
#[allow(dead_code)]
pub(crate) async fn scan_due_timers_once<R, F, Fut>(
    repo: &R,
    config: &TimerScannerConfig,
    fired_at: OffsetDateTime,
    submit_due_timer: F,
) where
    R: RunRepository + ?Sized,
    F: Fn(DueTimer, OffsetDateTime) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let due_timers = match repo
        .list_due_timers(fired_at, config.max_timers_per_scan)
        .await
    {
        Ok(due_timers) => due_timers,
        Err(error) => {
            tracing::warn!(?error, "timer scanner failed to list due timers");
            return;
        }
    };
    submit_due_page(
        repo,
        None,
        due_timers,
        1,
        fired_at,
        || true,
        &submit_due_timer,
    )
    .await;
}

#[cfg(test)]
pub(crate) async fn scan_due_timers_once_for_shard<R, F, Fut>(
    repo: &R,
    shard_id: ShardId,
    config: &TimerScannerConfig,
    fired_at: OffsetDateTime,
    submit_due_timer: F,
) where
    R: RunRepository + ?Sized,
    F: Fn(DueTimer, OffsetDateTime) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let due_timers = match repo
        .list_due_timers_for_shard(shard_id, fired_at, None, config.max_timers_per_scan)
        .await
    {
        Ok(due_timers) => due_timers.found,
        Err(error) => {
            tracing::warn!(
                ?error,
                shard_id = ?shard_id,
                "timer scanner failed to list due timers for shard"
            );
            return;
        }
    };
    let page = submit_due_page(
        repo,
        Some(shard_id),
        due_timers,
        1,
        fired_at,
        || true,
        &submit_due_timer,
    )
    .await;
    if page.deleted > 0 {
        runtime_metrics::record_scanner_stale_deleted("timer", shard_id.0, page.deleted);
    }
}

/// Volatile per-shard invalidations shared by commit paths and acquisition.
///
/// Storage remains authoritative. A timer whose notification is lost is found by the next
/// safety look at its shard, a minute after the last one at the latest.
#[derive(Clone, Debug, Default)]
pub(crate) struct TimerWake {
    wake: DeadlineWake,
    changed: Arc<Mutex<BTreeMap<ShardId, OffsetDateTime>>>,
    #[cfg(any(test, feature = "test-support"))]
    gate: Arc<std::sync::OnceLock<Arc<dyn HintGate>>>,
}

impl TimerWake {
    /// Attach once before acquisition or commit paths can announce timers.
    #[cfg(feature = "test-support")]
    pub(crate) fn set_hint_gate(&self, gate: Option<Arc<dyn HintGate>>) {
        if let Some(gate) = gate {
            self.gate
                .set(gate)
                .expect("timer gate attaches once before serving");
        }
    }

    /// Announce timers that are in the store, or may be because the commit's answer was
    /// lost. The listings hide the timers of a prepared run until it is published, so an
    /// announcement before that finds nothing. The cleanup after it changes nothing here.
    pub(crate) fn changed(&self, shard: ShardId, due: OffsetDateTime) {
        // The time goes with the notification, so that a gate that drops one drops both.
        tokeira_storage::send_hint!(
            self.gate.get(),
            Hint::new(
                "timer_deadline",
                ResourceKey::Named {
                    domain: "component".into(),
                    key: "timer_deadline".into(),
                },
                vec![ResourceKey::Shard(shard)],
                Rediscovery::Pass("TimerPass::run_once".into()),
            ),
            {
                let wake = self.clone();
                move || wake.note(shard, due)
            },
            self.note(shard, due)
        );
    }

    fn note(&self, shard: ShardId, due: OffsetDateTime) {
        let mut changed = self.changed.lock().expect("timer wake lock poisoned");
        changed
            .entry(shard)
            .and_modify(|old| *old = (*old).min(due))
            .or_insert(due);
        self.wake.changed(
            Some(due),
            #[cfg(any(test, feature = "test-support"))]
            Vec::new,
        );
    }

    /// Wait for the answer to `commit`, which writes a timer of `shard` that is due at `due`,
    /// and announce the timer again and again until it is there.
    ///
    /// The store may have applied the commit long before its answer arrives, and nobody can
    /// tell. A shard at rest would hear of the timer only then, so it is told every
    /// [`ANNOUNCED_EVERY`]. A timer that isn't due yet costs no look. The caller announces the
    /// timer once more if the answer says that it may be written.
    ///
    /// That also counts where the commit holds up the timer's own command. A look notes when
    /// it found the timer due, and history gets that time. What is queued after the timer
    /// stays behind it. A signal can come as soon as the timer is due, so a timer that is due
    /// before the first of these times is announced then, too.
    pub(crate) async fn until_answered<F: Future>(
        &self,
        shard: ShardId,
        due: Option<OffsetDateTime>,
        clock: &dyn Clock,
        commit: F,
    ) -> F::Output {
        let Some(due) = due else {
            return commit.await;
        };
        // Zero for a timer that is due already. The store can't have it yet, so a look now would
        // find nothing.
        let left = std::time::Duration::try_from(due - clock.now()).unwrap_or_default();
        let mut comes_due = !left.is_zero() && left < ANNOUNCED_EVERY;
        let mut at_deadline = pin!(tokio::time::sleep(left));
        let mut commit = pin!(commit);
        let mut next = Instant::now() + ANNOUNCED_EVERY;
        loop {
            tokio::select! {
                // An answer that is there makes one more announcement needless.
                biased;
                answer = &mut commit => return answer,
                () = &mut at_deadline, if comes_due => comes_due = false,
                () = tokio::time::sleep_until(next) => next = Instant::now() + ANNOUNCED_EVERY,
            }
            self.changed(shard, due);
        }
    }

    /// Take what was announced since the scanner last did.
    pub(crate) fn take_changed(&self) -> BTreeMap<ShardId, OffsetDateTime> {
        std::mem::take(&mut *self.changed.lock().expect("timer wake lock poisoned"))
    }
}

/// When the first timer of a stored run is due. This looks at all of the run's timers,
/// so ask before you take a lock that other runs wait for.
pub(crate) fn earliest_timer(state: &WorkflowState) -> Option<OffsetDateTime> {
    state.timers.values().map(|timer| timer.fire_at).min()
}

/// What to announce once the publication of a prepared run is answered, if anything.
///
/// The store keeps one run for each request, the first that was prepared. The answer has
/// that run, and `proposed`, the first timer of the run that this call prepared, can
/// belong to another. After an error `proposed` is all that the call knows. If another
/// run was published then, recovery finds it and announces its timers.
pub(crate) fn published_timer(
    proposed: Option<OffsetDateTime>,
    answer: &Result<PublicationResult>,
) -> Option<OffsetDateTime> {
    match answer {
        Ok(
            PublicationResult::Applied { new_run, .. }
            | PublicationResult::AlreadyPublished { new_run },
        ) => earliest_timer(new_run),
        Ok(PublicationResult::Conflict { .. }) => None,
        Err(_) => proposed.filter(|_| crate::errors::may_be_written(answer)),
    }
}

/// Capture timer hints before consuming a transition; announce them on every answer but
/// one that says that nothing was written.
pub(crate) fn earliest_timer_write(ops: &[tokeira_kernel::TimerOp]) -> Option<OffsetDateTime> {
    ops.iter()
        .filter_map(|op| match op {
            tokeira_kernel::TimerOp::Upsert(timer) => Some(timer.fire_at),
            tokeira_kernel::TimerOp::Delete { .. } => None,
        })
        .min()
}

/// What the scanner remembers of one shard.
///
/// It goes through the shard's due timers from the first to the last, a page at a time. One
/// such pass begins at the earliest one [`TimerScannerConfig::scan_interval`] after the last.
/// A pass that finds no due timer lets the shard rest.
#[derive(Debug)]
struct TimerScan {
    acquisition: ShardAcquisition,
    times: LookTimes<OffsetDateTime>,
    /// When the last look ended, on a clock that nobody can put back.
    looked: Instant,
    part: LoopPart,
    /// The last timer that this pass has read. The next page begins behind it.
    after: Option<DueTimer>,
    /// The timers whose command failed in this pass. The next pass tries them again.
    failed: BTreeSet<FailedTimer>,
    /// When the next look begins a new pass.
    pass: OffsetDateTime,
}

impl TimerScan {
    /// A shard that this process has just taken over. Nobody has looked at it, so it is due.
    fn new(acquisition: ShardAcquisition, pace: std::time::Duration, now: OffsetDateTime) -> Self {
        Self {
            acquisition,
            // Timers are due on time and not at a distance from the last look.
            times: LookTimes::new(pace, std::time::Duration::ZERO, now),
            looked: Instant::now(),
            part: LoopPart::new(BackgroundLoopLabel::Timers),
            after: None,
            failed: BTreeSet::new(),
            pass: now,
        }
    }

    /// A timer that is due at `due` is in the store, or may be.
    fn announced(&mut self, due: OffsetDateTime) {
        self.times.wake(due);
        // It can sort before the rows that this pass has read. What failed stays remembered.
        if self
            .after
            .as_ref()
            .is_some_and(|after| due <= after.fire_at)
        {
            self.after = None;
        }
    }

    /// How long until the next look. Zero means that it is due.
    ///
    /// The loop never sets a look further ahead than the pace, or the longest rest. One that
    /// is further away was set by a clock that has been put back since, so it is due too. A
    /// smaller step back can't be seen that way, and several could put the look off for ever.
    /// So the time since the last look counts as well, by a clock that only goes forward.
    fn remaining(&self, pace: std::time::Duration, now: OffsetDateTime) -> std::time::Duration {
        let longest = if self.times.rests() {
            self.times.longest_wait()
        } else {
            pace
        };
        until(self.times.next(), longest, now).min(longest.saturating_sub(self.looked.elapsed()))
    }

    /// A look begins. The first one of a pass starts at the first timer again.
    fn begin(&mut self, pace: std::time::Duration, now: OffsetDateTime) {
        if until(self.pass, pace, now).is_zero() {
            self.after = None;
            self.failed.clear();
            self.pass = tokeira_kernel::deadline_after(
                now,
                time::Duration::try_from(pace).unwrap_or(time::Duration::MAX),
            );
        }
        self.times.begin(now);
    }

    /// The look found a due timer, failed or was given up. The next one is at `next`.
    fn busy(&mut self, next: OffsetDateTime) {
        self.times.busy(next);
        self.looked = Instant::now();
        self.part.set_resting(false);
    }

    /// The look ended at `now` and found no due timer. The first one comes due at `due`, if
    /// that is soon.
    fn rest(&mut self, now: OffsetDateTime, due: Option<OffsetDateTime>) {
        self.times.nothing(now, due);
        self.looked = Instant::now();
        self.part.set_resting(true);
    }
}

/// How long until `at`. Zero if that is past, and also if it is further ahead than `longest`,
/// because then the clock was put back since `at` was set.
fn until(
    at: OffsetDateTime,
    longest: std::time::Duration,
    now: OffsetDateTime,
) -> std::time::Duration {
    std::time::Duration::try_from(at - now)
        .ok()
        .filter(|wait| *wait <= longest)
        .unwrap_or_default()
}

/// Submit durable timers when they are due, and list only the shards that a look is due for.
///
/// A shard without a due timer rests. It is looked at when a timer comes due that a look or
/// an announcement has told of, and for safety: a second after the last look, then two, and
/// so on up to a minute. Pages of a backlog follow each other at once.
pub(crate) async fn run_timer_scanner<R>(
    repo: Arc<R>,
    lanes: Vec<LaneHandle>,
    lane_count: usize,
    shard_owner: Arc<RwLock<ShardOwner>>,
    config: TimerScannerConfig,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
) where
    R: RunRepository + 'static,
{
    run_timer_scanner_with_submit(
        repo,
        shard_owner,
        config,
        cancel,
        clock,
        lane_count,
        |due, fired_at| {
            let lane = pick_lane_for_run_key(&lanes, lane_count, due.run_key).clone();
            async move {
                lane.submit(due.run_key, command_for_due_timer(due, fired_at))
                    .await
                    .map(|_| ())
            }
        },
    )
    .await;
}

/// Keep storage paging and wake planning identical in production and controlled
/// submission tests; the closure owns the authoritative lane transition.
///
/// `lane_count` must be the count `submit` routes with, so a page's rows are
/// grouped by the lane their commands land on (see `submit_due_page`).
pub(crate) async fn run_timer_scanner_with_submit<R, F, Fut>(
    repo: Arc<R>,
    owner: Arc<RwLock<ShardOwner>>,
    config: TimerScannerConfig,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
    lane_count: usize,
    submit: F,
) where
    R: RunRepository + 'static,
    F: Fn(DueTimer, OffsetDateTime) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let wake = owner
        .read()
        .expect("shard owner lock poisoned")
        .timer_wake
        .clone();
    let mut pass = TimerPass::new(config.scan_interval);
    // Checked before each wait as well as during it: a pass that gave up its read
    // leaves that shard due at once, and the select below, which has no fixed
    // order, could choose the elapsed wait over the cancellation.
    while !cancel.is_cancelled() {
        let delay = pass.plan(&owner, clock.as_ref());
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = wake.wake.notify.notified() => continue,
            _ = tokio::time::sleep(delay) => {}
        }
        pass.run_once(
            repo.as_ref(),
            &owner,
            &config,
            clock.as_ref(),
            &cancel,
            lane_count,
            &submit,
        )
        .await;
    }
}

/// The shards of this process, and when each is looked at.
pub(crate) struct TimerPass {
    /// How far apart the passes over a shard with due timers are.
    pace: std::time::Duration,
    scans: BTreeMap<ShardId, TimerScan>,
}

impl TimerPass {
    /// A scanner that knows no shard yet. [`plan`](Self::plan) adds those that are active.
    pub(crate) fn new(pace: std::time::Duration) -> Self {
        Self {
            pace,
            scans: BTreeMap::new(),
        }
    }

    /// Take note of the shards that have come or gone and of the timers that were announced,
    /// and say how long to wait for the next look.
    ///
    /// The wait is never longer than the pace. Timers are due by the wall clock, which can
    /// jump ahead of the clock that the wait is measured on. So the caller comes back that
    /// often and compares, which asks the store nothing.
    pub(crate) fn plan(
        &mut self,
        owner: &Arc<RwLock<ShardOwner>>,
        clock: &dyn Clock,
    ) -> std::time::Duration {
        let wake = owner
            .read()
            .expect("shard owner lock poisoned")
            .timer_wake
            .clone();
        let now = clock.now();
        let revision = wake.wake.begin_plan();
        {
            // Ownership precedes the notification lock, as on commit/activation.
            // No storage I/O holds either lock.
            let owner = owner.read().expect("shard owner lock poisoned");
            self.scans
                .retain(|_, scan| owner.acquisition_active(&scan.acquisition));
            for shard in owner.active_shards() {
                self.scans.entry(shard).or_insert_with(|| {
                    let acquisition = owner.acquisition(shard);
                    TimerScan::new(
                        acquisition.expect("active acquisition exists"),
                        self.pace,
                        now,
                    )
                });
            }
            for (shard, due) in wake.take_changed() {
                if let Some(scan) = self.scans.get_mut(&shard) {
                    scan.announced(due);
                }
            }
        }
        let delay = self
            .scans
            .values()
            .map(|scan| scan.remaining(self.pace, now))
            .fold(self.pace, std::time::Duration::min);
        wake.wake.plan(now, revision, delay)
    }

    /// Consume the planned page work, retaining failed rows and unvisited continuation.
    ///
    /// Once `cancel` fires, nothing new begins: a storage read in progress is given
    /// up, and the rest of a page already read is not submitted. Either could
    /// wait on the store for as long as it is slow, and neither loses a timer,
    /// because the shard stays due from a place at or before the rows it still
    /// has. A submitted timer is waited for instead. Its lane owns the command
    /// from the moment it accepts it and commits it whether or not anyone is
    /// waiting, so leaving early would only hide the outcome and lose the
    /// settlement of a refused row. If the process exits before the reply, the
    /// commit either landed, which removed the timer's row in the same
    /// transaction, or did not, and the row is still due for the shard's next
    /// owner.
    pub(crate) async fn run_once<R, F, Fut>(
        &mut self,
        repo: &R,
        owner: &Arc<RwLock<ShardOwner>>,
        config: &TimerScannerConfig,
        clock: &dyn Clock,
        cancel: &CancellationToken,
        lane_count: usize,
        submit: &F,
    ) where
        R: RunRepository + 'static,
        F: Fn(DueTimer, OffsetDateTime) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let wake = owner
            .read()
            .expect("shard owner lock poisoned")
            .timer_wake
            .clone();
        wake.wake.start_scan(clock.now());
        let pace = self.pace;
        for (shard, scan) in &mut self.scans {
            // The looks before this one took time, so each shard has a time of its own.
            let now = clock.now();
            if !scan.remaining(pace, now).is_zero() {
                continue;
            }
            let active = |scan: &TimerScan| {
                owner
                    .read()
                    .expect("shard owner lock poisoned")
                    .acquisition_active(&scan.acquisition)
            };
            if !active(scan) {
                // The next plan drops it.
                continue;
            }
            scan.begin(pace, now);
            runtime_metrics::record_scanner_tick("timer", shard.0);
            let horizon = tokeira_kernel::deadline_after(
                now,
                time::Duration::try_from(pace).unwrap_or(time::Duration::MAX),
            );
            let read = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // What made this shard due is answered. Put it back, or its rows would
                    // wait for the next pass. The shards after it are still due.
                    scan.busy(now);
                    return;
                }
                read = async {
                    // Counted as the read is sent, which a cancellation before it prevents.
                    scan.part.look();
                    let after = scan.after.as_ref();
                    repo.list_due_timers_for_shard(
                        *shard,
                        horizon,
                        after,
                        config.max_timers_per_scan,
                    )
                    .await
                } => read,
            };
            let look = match read {
                Ok(look) => look,
                Err(error) => {
                    tracing::warn!(?error, "timer look-ahead failed");
                    scan.busy(scan.pass);
                    continue;
                }
            };
            let full_page =
                config.max_timers_per_scan > 0 && look.found.len() == config.max_timers_per_scan;
            let from_the_first = scan.after.is_none();
            let mut future = None;
            let mut due_rows = Vec::new();
            for due in look.found {
                if due.fire_at > now {
                    future = Some(due.fire_at);
                    break;
                }
                // The cursor passes every due row now, before any submission
                // finishes, so out-of-order replies cannot move it backwards.
                scan.after = Some(due.clone());
                if !scan
                    .failed
                    .contains(&(due.fire_at, due.run_key, due.timer_id.clone()))
                {
                    due_rows.push(due);
                }
            }
            if from_the_first && scan.after.is_none() && active(scan) && repo.wakes().may_rest() {
                // No timer is due, not even one whose command failed.
                scan.rest(clock.now(), future.or(look.next));
                continue;
            }
            let page = submit_due_page(
                repo,
                Some(*shard),
                due_rows,
                lane_count,
                now,
                || {
                    let admitted = !cancel.is_cancelled() && active(scan);
                    if admitted {
                        runtime_metrics::record_scanner_dispatched("timer", shard.0);
                    }
                    admitted
                },
                submit,
            )
            .await;
            scan.failed.extend(page.failed);
            if page.deleted > 0 {
                runtime_metrics::record_scanner_stale_deleted("timer", shard.0, page.deleted);
            }
            if cancel.is_cancelled() {
                // The cursor passed the whole page before its first submission,
                // so it may be beyond rows that no lane was given. Start the
                // shard again: a timer that fired has no row left to find.
                scan.after = None;
                scan.busy(now);
                return;
            }
            scan.busy(match future {
                // More of them may be due.
                None if full_page => now,
                None => scan.pass,
                Some(due) => due.min(scan.pass),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use proptest::prelude::*;
    use tokeira_types::RunKey;
    use uuid::Uuid;

    // A lane refusal is transient: the due timer's row stays for a later pass.
    #[tokio::test]
    async fn a_refused_due_timer_keeps_its_row() {
        let repo = tokeira_storage::InMemoryStore::default();
        let due = DueTimer {
            run_key: RunKey::new(),
            timer_id: "timer".into(),
            fire_at: OffsetDateTime::UNIX_EPOCH,
        };
        for refusal in [
            anyhow::Error::new(crate::WorkflowBusy),
            anyhow::Error::new(crate::LaneOverloaded),
        ] {
            assert!(rejected_because_run_is_gone(&refusal).is_none());
            assert!(!settle_failed_due_timer(&repo, None, &due, &refusal).await);
        }
    }

    // A timer rejected because its run is missing keeps that reason, so storage
    // can keep the row of a run still being materialized (`bounded-bulk-writes`).
    #[test]
    fn a_stale_timers_reason_is_the_kernels() {
        let rejection = |reject| anyhow::Error::new(KernelRejected(reject));
        assert_eq!(
            rejected_because_run_is_gone(&rejection(Reject::MissingRun)),
            Some(StaleTimer::RunMissing)
        );
        assert_eq!(
            rejected_because_run_is_gone(&rejection(Reject::RunClosed(
                tokeira_types::ExecutionStatus::Completed
            ))),
            Some(StaleTimer::RunClosed)
        );
        assert_eq!(
            rejected_because_run_is_gone(&rejection(Reject::UnknownTimer("t".into()))),
            None
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: shard-aware-lane-routing, Property 1: Shard-to-lane computation correctness
        #[test]
        fn property_shard_to_lane_computation(shard in any::<u32>(), lane_count in 1usize..64usize) {
            prop_assert_eq!(
                lane_index_for(ShardId(shard), lane_count),
                shard as usize % lane_count
            );
        }

        // Feature: shard-aware-lane-routing, Property 3: Lane index bounds
        #[test]
        fn property_lane_index_bounds(shard in any::<u32>(), lane_count in 1usize..64usize) {
            let index = lane_index_for(ShardId(shard), lane_count);
            prop_assert!(index < lane_count);
        }
    }

    #[test]
    fn test_lane_index_for_basic() {
        assert_eq!(lane_index_for(ShardId(0), 4), 0);
        assert_eq!(lane_index_for(ShardId(7), 4), 3);
    }

    #[test]
    fn test_lane_count_one_always_zero() {
        assert_eq!(lane_index_for(ShardId(u32::MAX), 1), 0);
    }

    #[test]
    fn run_key_routing_reaches_all_lanes_for_fixed_sample() {
        let lane_count = 64;
        let lanes = (0..10_000u128)
            .map(|value| lane_index_for_run_key(RunKey(Uuid::from_u128(value)), lane_count))
            .collect::<BTreeSet<_>>();

        assert_eq!(lanes.len(), lane_count);
    }

    #[test]
    fn delayed_start_timer_routes_to_internal_start_delay_command() {
        let fired_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let run_key = RunKey::new();
        let delayed = DueTimer {
            run_key,
            timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
            fire_at: fired_at,
        };
        let user_timer = DueTimer {
            run_key,
            timer_id: "timer-1".to_string(),
            fire_at: fired_at,
        };

        assert!(matches!(
            command_for_due_timer(delayed, fired_at),
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest {
                fired_at: observed
            }) if observed == fired_at
        ));
        assert!(matches!(
            command_for_due_timer(user_timer, fired_at),
            Command::TimerDue(TimerDueRequest {
                timer_id,
                fired_at: observed
            }) if timer_id == "timer-1" && observed == fired_at
        ));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: shard-aware-lane-routing, Property 2: Shard-lane affinity
        #[test]
        fn property_shard_lane_affinity(run_a in any::<u128>(), run_b in any::<u128>(), shard_count in 1u32..64u32, lane_count in 1usize..64usize) {
            let a = RunKey(Uuid::from_u128(run_a));
            let b = RunKey(Uuid::from_u128(run_b));
            let shard_a = crate::shard::shard_for(a, shard_count);
            let shard_b = crate::shard::shard_for(b, shard_count);

            if shard_a == shard_b {
                prop_assert_eq!(
                    lane_index_for(shard_a, lane_count),
                    lane_index_for(shard_b, lane_count)
                );
            }
        }

        // Feature: shard-aware-lane-routing, Property 4: End-to-end routing determinism
        #[test]
        fn property_end_to_end_routing_determinism(run in any::<u128>(), shard_count in 1u32..64u32, lane_count in 1usize..64usize) {
            let run_key = RunKey(Uuid::from_u128(run));
            let shard_id = crate::shard::shard_for(run_key, shard_count);
            prop_assert_eq!(
                lane_index_for(shard_id, lane_count),
                lane_index_for(shard_id, lane_count)
            );
        }

        // Feature: shard-aware-lane-routing, Property 5: RunKey-to-lane affinity through shard derivation
        #[test]
        fn property_runkey_to_lane_affinity(run_a in any::<u128>(), run_b in any::<u128>(), shard_count in 1u32..64u32, lane_count in 1usize..64usize) {
            let a = RunKey(Uuid::from_u128(run_a));
            let b = RunKey(Uuid::from_u128(run_b));
            let shard_a = crate::shard::shard_for(a, shard_count);
            let shard_b = crate::shard::shard_for(b, shard_count);

            if shard_a == shard_b {
                prop_assert_eq!(
                    lane_index_for(shard_a, lane_count),
                    lane_index_for(shard_b, lane_count)
                );
            }
        }
    }
}

#[cfg(test)]
mod deadline_tests;
#[cfg(test)]
mod rest_tests;
