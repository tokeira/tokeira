//! Read-only sticky recovery, owned by one repaired execution acquisition.
//!
//! FIFO permits share node capacity fairly between homes. A home retains its
//! cursor only in this task, and releases its permit before its next period.
//! Completed rows advance the cursor even within a page; an incomplete read
//! retries only the unhandled suffix. Nothing here writes durable state.
//!
//! A home without a pending sticky task rests: it is read a second after such a
//! task was scheduled, and otherwise for safety only. Every sticky task ends the
//! rest, also one that a worker's server has accepted. That server can crash
//! afterwards, and nobody would tell this one. Only the shard's owner writes the
//! tasks of a home, so this holds in a fleet too.

use std::{collections::BTreeMap, num::NonZeroU32, sync::Mutex};

use super::*;
use crate::discovery::QueueHome;
use tokeira_clock::look_times::LookTimes;
use tokeira_observability::{BackgroundLoopLabel, LoopPart};
use tokeira_storage::{WorkflowDispatchRow, codec::ReportedRuns};
use tokeira_types::RunKey;
use tokio::{
    sync::Semaphore,
    time::{Duration, Instant},
};

/// How far apart the reads of a home with a pending sticky task are.
const PERIOD: Duration = Duration::from_secs(1);
/// How much later than necessary a home is read for a task that was written. The wait is on
/// another clock than the task's age, and a read a moment too early would leave the task to
/// the next one, a whole [`PERIOD`] later.
const BETWEEN_CLOCKS: Duration = Duration::from_millis(10);
const CONCURRENCY: usize = 8;
const PAGE_SIZE: u32 = 64;

#[cfg(test)]
#[path = "sweep_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "sweep_rest_tests.rs"]
mod rest_tests;

/// Node-wide fair page capacity and per-home registration/rate limits.
#[derive(Debug)]
pub(super) struct Sweeps {
    started: Mutex<BTreeMap<ShardId, SweepHome>>,
    capacity: Semaphore,
    /// The unreadable runs that a pass has logged. The next one meets them again.
    reported: ReportedRuns,
}

#[derive(Debug)]
struct SweepHome {
    generation: u64,
    last_query: Option<Instant>,
}

impl Default for Sweeps {
    fn default() -> Self {
        Self {
            started: Mutex::new(BTreeMap::new()),
            capacity: Semaphore::new(CONCURRENCY),
            reported: ReportedRuns::default(),
        }
    }
}

impl<R: RunRepository + 'static> WorkflowDelivery<R> {
    /// Install once after repair and activation, including exclusive startup.
    /// Remember only the latest generation per home, never a durable cursor.
    pub(crate) fn start_sticky_sweep(self: &Arc<Self>, acquisition: ShardAcquisition) {
        let owner = self.homes.owner.read().expect("shard owner lock poisoned");
        if !owner.acquisition_active(&acquisition)
            || self.shutdown.cancellation_token().is_cancelled()
        {
            return;
        }
        // Same lock order as acquisition replacement: a delayed old activation
        // cannot register a sweep for the replacement's generation.
        let mut started = self
            .sweeps
            .started
            .lock()
            .expect("sticky sweep lock poisoned");
        if started
            .get(&acquisition.shard_id)
            .is_some_and(|home| home.generation == acquisition.generation)
        {
            return;
        }
        started
            .entry(acquisition.shard_id)
            .and_modify(|home| home.generation = acquisition.generation)
            .or_insert(SweepHome {
                generation: acquisition.generation,
                last_query: None,
            });
        if !self.shutdown.is_manual() {
            let _task = self.shutdown.spawn(run(self.clone(), acquisition));
        }
    }

    fn active(&self, acquisition: &ShardAcquisition) -> bool {
        self.homes
            .owner
            .read()
            .expect("shard owner lock poisoned")
            .acquisition_active(acquisition)
    }

    async fn recover(
        &self,
        offer: WorkflowOffer,
        acquisition: &ShardAcquisition,
        state: &WorkflowState,
    ) -> Result<bool, WorkflowOfferError> {
        if !self.active(acquisition) {
            return Ok(false);
        }
        let sender = self
            .sender
            .read()
            .expect("offer sender lock poisoned")
            .clone();
        let destination = self.destination(&offer.hint.task.queue);
        if let Some(sender) = sender {
            return Ok(sender.try_enqueue(
                offer,
                acquisition.clone(),
                PublicationSource::Recovery,
                destination,
                Instant::now(),
                false,
                self.clock.now(),
            ) != sender::EnqueueOutcome::Refused);
        }
        // Exclusive modes have no remote scheduler. Reuse receiver policy and
        // normal fallback under the same total budget, outside every run lane.
        let result = tokio::time::timeout(sender::TOTAL, async {
            let mut result = tokio::time::timeout(
                sender::ATTEMPT,
                self.receive(&offer, destination, OfferSource::Local),
            )
            .await
            .unwrap_or(Err(WorkflowOfferError::Deadline));
            sender::record_result(PublicationSource::Recovery, result);
            if let Ok(WorkflowOfferOutcome::StickyUnavailable(reason)) = result {
                sender::record_sticky(reason);
                // This pass already validated the run. Local fallback needs a
                // current routing lookup, not another hydration of that same run.
                let origin = offer
                    .hint
                    .sticky_origin
                    .as_ref()
                    .expect("sticky fallback has origin");
                let registry = self
                    .registry
                    .read()
                    .expect("deployment registry lock poisoned")
                    .clone();
                let queue = tokio::time::timeout(
                    sender::ATTEMPT,
                    fallback_target(registry.as_ref(), state, origin.normal_queue.clone()),
                )
                .await
                .map_err(|_| WorkflowOfferError::Deadline)?
                .map_err(|_| WorkflowOfferError::Routing)?;
                if !self.active(acquisition) {
                    return Ok(false);
                }
                let mut fallback = offer;
                fallback.hint.task.queue = queue;
                fallback.hint.task.sticky_preferred = None;
                fallback.hint.task.normal_queue = None;
                // The origin and absolute deadline survive the volatile retarget.
                result = tokio::time::timeout(
                    sender::ATTEMPT,
                    self.receive(
                        &fallback,
                        self.destination(&fallback.hint.task.queue),
                        OfferSource::Local,
                    ),
                )
                .await
                .unwrap_or(Err(WorkflowOfferError::Deadline));
                sender::record_result(PublicationSource::Recovery, result);
            }
            result.map(|reply| {
                matches!(
                    reply,
                    WorkflowOfferOutcome::Admitted | WorkflowOfferOutcome::Known
                )
            })
        })
        .await;
        result.unwrap_or(Err(WorkflowOfferError::Deadline))
    }
}

fn skipped(reason: &'static str) {
    metrics::counter!(crate::metrics::WORKFLOW_OFFER_SWEEP_SKIPPED_TOTAL, "reason" => reason)
        .increment(1);
}

async fn examine<R: RunRepository + 'static>(
    delivery: &WorkflowDelivery<R>,
    acquisition: &ShardAcquisition,
    candidate: &WorkflowDispatchRow,
) -> Result<()> {
    metrics::counter!(crate::metrics::WORKFLOW_OFFER_SWEEP_EXAMINED_TOTAL).increment(1);
    if !delivery.active(acquisition) {
        skipped("ownership");
        anyhow::bail!("sticky recovery acquisition ended");
    }
    let now = delivery.clock.now();
    if candidate
        .schedule_to_start_deadline
        .is_some_and(|at| at <= now)
    {
        skipped("expired");
        return Ok(());
    }
    // Let publication use its entire retry budget before duplicating its read
    // and delivery work. Wrapping will revisit this row without a durable bit.
    if now - candidate.scheduled_at
        < time::Duration::try_from(sender::TOTAL).expect("bounded sender budget")
    {
        skipped("recent");
        return Ok(());
    }
    let loaded = tokio::time::timeout(
        PERIOD,
        tokeira_storage::read_probe::scope(
            "sticky-recovery",
            delivery.repo.load_run(candidate.incarnation.run_key),
        ),
    )
    .await?;
    let state = match loaded {
        Ok(LoadedRun::Existing(state)) => state,
        Ok(LoadedRun::Absent) => {
            skipped("missing");
            return Ok(());
        }
        // A retry of the page starts at this row again, so an error here would hold
        // back every later run until this row's deadline passes.
        Err(error)
            if delivery.sweeps.reported.skip(
                candidate.incarnation.run_key,
                "sticky recovery",
                &error,
            ) =>
        {
            skipped("unreadable");
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    // Compare all durable intent, not just the task number: affinity or
    // routing can change while retaining the same logical incarnation.
    if derive_workflow_dispatch(&state, acquisition.shard_id).as_ref() != Some(candidate) {
        skipped("stale");
        return Ok(());
    }
    if !delivery.active(acquisition) {
        skipped("ownership");
        anyhow::bail!("sticky recovery acquisition ended");
    }
    let Some(offer) = WorkflowOffer::from_state(&state, acquisition.shard_id)? else {
        skipped("stale");
        return Ok(());
    };
    if offer
        .hint
        .task
        .sticky_deadline
        .is_some_and(|at| at <= delivery.clock.now())
    {
        skipped("expired");
        return Ok(());
    }
    match delivery.recover(offer, acquisition, &state).await {
        Ok(true) => {
            metrics::counter!(crate::metrics::WORKFLOW_OFFER_SWEEP_ENQUEUED_TOTAL).increment(1)
        }
        Ok(false) => skipped("refused"),
        Err(error) => skipped(error.label()),
    }
    Ok(())
}

/// Read a page and offer its tasks again. Whether the home has none at all.
///
/// A row counts whatever becomes of it: one that is too young, that nobody accepts or that
/// can't be read has to be met again a second later.
async fn page<R: RunRepository + 'static>(
    delivery: &WorkflowDelivery<R>,
    acquisition: &ShardAcquisition,
    cursor: &mut Option<RunKey>,
) -> Result<bool> {
    // The end of a longer scan says nothing of the rows before it.
    let from_the_start = cursor.is_none();
    let page = tokio::time::timeout(
        PERIOD,
        delivery.repo.list_sticky_workflow_dispatch(
            acquisition.shard_id,
            *cursor,
            NonZeroU32::new(PAGE_SIZE).expect("positive sticky page size"),
        ),
    )
    .await??;
    let empty = from_the_start && page.last_examined.is_none();
    for candidate in page.candidates {
        examine(delivery, acquisition, &candidate).await?;
        // The repository's continuation is exclusive. Leave it before a failed
        // row so retry includes that row, while retaining all completed progress.
        *cursor = Some(candidate.incarnation.run_key);
    }
    *cursor = if page.exhausted {
        None
    } else {
        page.last_examined
    };
    Ok(empty)
}

async fn run<R: RunRepository + 'static>(
    delivery: Arc<WorkflowDelivery<R>>,
    acquisition: ShardAcquisition,
) {
    let shutdown = delivery.shutdown.cancellation_token();
    let home = QueueHome {
        id: acquisition.shard_id,
        generation: acquisition.generation,
        cancel: acquisition.cancel.clone(),
        deadline: acquisition.deadline.clone(),
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {},
        _ = home.retired() => {},
        _ = async {
            let wakes = delivery.repo.wakes();
            // Replacement restarts traversal, but does not reset the home's
            // query rate. Keep pacing even across rapid reacquisitions.
            let last_query = delivery.sweeps.started.lock().expect("sticky sweep lock poisoned")
                .get(&acquisition.shard_id).and_then(|home| home.last_query);
            let first = last_query.map_or_else(Instant::now, |at| at + PERIOD);
            let mut pass = HomeSweep::new(first);
            loop {
                tokio::select! {
                    // Listen before the first read begins, so that it can miss no commit.
                    biased;
                    scheduled_at = wakes.sticky(acquisition.shard_id) => {
                        pass.written(delivery.clock.now() - scheduled_at);
                    }
                    () = tokio::time::sleep_until(pass.next()) => {},
                }
                if Instant::now() < pass.next() { continue; }
                if !pass.run_once(&delivery, &acquisition).await { return; }
            }
        } => {},
    }
}

/// Page progress survives incomplete reads; backoff belongs to the same home.
struct HomeSweep {
    cursor: Option<RunKey>,
    failures: u32,
    times: LookTimes<Instant>,
    /// When the pause after the last read ends. A task that is written meanwhile doesn't
    /// shorten it, not even the long one after failures.
    pause_ends: Instant,
    part: LoopPart,
}

impl HomeSweep {
    /// A home that nobody has read yet. It is read at `first`.
    fn new(first: Instant) -> Self {
        Self {
            cursor: None,
            failures: 0,
            times: LookTimes::new(PERIOD, PERIOD, first),
            pause_ends: first,
            part: LoopPart::new(BackgroundLoopLabel::Sticky),
        }
    }

    fn next(&self) -> Instant {
        self.times.next().max(self.pause_ends)
    }

    /// A sticky task was written that was scheduled `age` ago. A read leaves it alone while its
    /// own delivery is under way, which takes [`sender::TOTAL`] at most.
    ///
    /// The time counts from when the task was scheduled and not from now. The answer to its
    /// commit may have been slow, and its worker's queue may take it for two seconds only.
    fn written(&mut self, age: time::Duration) {
        // Less than nothing if another node's clock was ahead when it scheduled the task.
        let age = Duration::try_from(age).unwrap_or_default();
        let wait = (sender::TOTAL + BETWEEN_CLOCKS)
            .saturating_sub(age)
            .min(sender::TOTAL);
        self.times.wake(Instant::now() + wait);
    }

    /// Read one page. Whether the home still belongs to this sweep.
    async fn run_once<R: RunRepository + 'static>(
        &mut self,
        delivery: &WorkflowDelivery<R>,
        acquisition: &ShardAcquisition,
    ) -> bool {
        let permit = delivery
            .sweeps
            .capacity
            .acquire()
            .await
            .expect("sticky capacity stays open");
        if let Some(home) = delivery
            .sweeps
            .started
            .lock()
            .expect("sticky sweep lock poisoned")
            .get_mut(&acquisition.shard_id)
        {
            if home.generation != acquisition.generation {
                return false;
            }
            home.last_query = Some(Instant::now());
        }
        self.times.begin(Instant::now());
        // Individual reads are bounded, but a whole page may take longer
        // than one second. Timing out the whole page could starve its tail.
        let result = if delivery.active(acquisition) {
            self.part.look();
            page(delivery, acquisition, &mut self.cursor).await
        } else {
            Err(anyhow::anyhow!("sticky recovery acquisition ended"))
        };
        drop(permit);
        let empty = match result {
            Ok(empty) => {
                self.failures = 0;
                empty
            }
            Err(_) => {
                self.failures = (self.failures + 1).min(5);
                skipped("incomplete");
                false
            }
        };
        // Completion-based pacing is conservative: never two page
        // queries within a second, even after a slow or refused page.
        let ended = Instant::now();
        self.pause_ends = ended + PERIOD * (1 << self.failures);
        if empty && delivery.repo.wakes().may_rest() {
            self.times.nothing(ended, None);
        } else {
            self.times.busy(self.pause_ends);
        }
        self.part.set_resting(self.times.rests());
        true
    }
}

/// Manual sweeps retain one cursor per repaired acquisition, as the drivers do.
#[cfg(feature = "test-support")]
pub(crate) struct StickyPass<R> {
    delivery: Arc<WorkflowDelivery<R>>,
    homes: BTreeMap<ShardId, (u64, HomeSweep)>,
}

#[cfg(feature = "test-support")]
impl<R: RunRepository + 'static> StickyPass<R> {
    /// Retain independent cursors for acquisitions without starting their sweep tasks.
    pub(crate) fn new(delivery: Arc<WorkflowDelivery<R>>) -> Self {
        Self {
            delivery,
            homes: BTreeMap::new(),
        }
    }

    /// Advance one page per active acquisition, forgetting progress only on replacement.
    ///
    /// The caller decides when, so a home that rests is read as well.
    pub(crate) async fn run_once(&mut self) {
        let acquisitions = {
            let owner = self
                .delivery
                .homes
                .owner
                .read()
                .expect("shard owner lock poisoned");
            owner
                .active_shards()
                .filter_map(|home| owner.acquisition(home))
                .collect::<Vec<_>>()
        };
        self.homes.retain(|home, (generation, _)| {
            acquisitions
                .iter()
                .any(|a| a.shard_id == *home && a.generation == *generation)
        });
        for acquisition in acquisitions {
            let (_, pass) = self
                .homes
                .entry(acquisition.shard_id)
                .or_insert_with(|| (acquisition.generation, HomeSweep::new(Instant::now())));
            pass.run_once(&self.delivery, &acquisition).await;
        }
    }
}
