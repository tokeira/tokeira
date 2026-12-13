//! Embedded-only warm raw DSQL connection reservoir.
//!
//! This reservoir is intentionally separate from the established distributed
//! `tokeirad` reservoir. It owns a deliberately small set of physical
//! `PgConnection`s within a process-local slot budget, books every connect
//! from a ledger of its own in memory (the engine owns its cluster), and
//! provides deadline-aware warmup and shutdown without DynamoDB.

use std::{
    error::Error as StdError,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use sqlx::PgConnection;
use tokeira_observability::OutcomeLabel;
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    task::JoinHandle,
};

use crate::metrics;

// The embedded pool's connections live as long as the distributed
// reservoir's: both are bounded by DSQL's connection duration, not by the IAM
// token, which DSQL checks only when a connection opens.
pub(crate) use super::reservoir::{GUARD_WINDOW, assign_lifetime};
use super::{
    MIN_TARGET, PhysicalConnectionFactory, ReservoirConfig,
    connection_factory::create_within_timeout,
    ledger::{Ledger, PROBE_TIMEOUT, Priority},
    operation::BrokenFlag,
};
pub(crate) const SCAN_INTERVAL: StdDuration = StdDuration::from_secs(1);
pub(crate) const REFILLER_IDLE_INTERVAL: StdDuration = StdDuration::from_millis(100);
/// The shortest wait before a refiller asks the ledger again after it booked
/// nothing.
const LEAST_RETRY: StdDuration = StdDuration::from_millis(1);

/// The embedded pool's slot budget: the physical connections it may hold.
///
/// Callers must acquire a slot before booking a connect, and must release
/// exactly one slot on every path that discards or fails to create the
/// corresponding connection.
#[async_trait]
pub(crate) trait EmbeddedSlots: fmt::Debug + Send + Sync {
    /// Validate the slot budget before reservoir warmup.
    async fn validate(&self) -> Result<()>;

    /// Reserve capacity for one physical connection.
    async fn acquire_slot(&self) -> Result<()>;

    /// Release capacity for exactly one retired or failed connection.
    fn release_slot(&self);

    /// Number of physical slots currently charged.
    fn used_slots(&self) -> usize;

    /// Stop new reservations and verify that every slot was released.
    async fn shutdown(&self) -> Result<()>;
}

/// The slot budget of one exclusive embedded engine process.
#[derive(Debug)]
pub(crate) struct ProcessLocalSlots {
    max_slots: usize,
    used_slots: AtomicUsize,
    slot_changed: Notify,
    closed: AtomicBool,
}

impl ProcessLocalSlots {
    pub(crate) fn new(max_slots: usize) -> Result<Self> {
        if max_slots == 0 {
            bail!("process-local DSQL max_slots must be greater than zero");
        }
        Ok(Self {
            max_slots,
            used_slots: AtomicUsize::new(0),
            slot_changed: Notify::new(),
            closed: AtomicBool::new(false),
        })
    }

    fn try_acquire_slot(&self) -> Result<bool> {
        if self.closed.load(Ordering::Acquire) {
            bail!("process-local DSQL slot budget is closed");
        }
        let mut used = self.used_slots.load(Ordering::Acquire);
        while used < self.max_slots {
            match self.used_slots.compare_exchange(
                used,
                used + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(true),
                Err(actual) => used = actual,
            }
        }
        Ok(false)
    }
}

#[async_trait]
impl EmbeddedSlots for ProcessLocalSlots {
    async fn validate(&self) -> Result<()> {
        Ok(())
    }

    async fn acquire_slot(&self) -> Result<()> {
        loop {
            let notified = self.slot_changed.notified();
            if self.try_acquire_slot()? {
                return Ok(());
            }
            notified.await;
        }
    }

    fn release_slot(&self) {
        let mut used = self.used_slots.load(Ordering::Acquire);
        while used > 0 {
            match self.used_slots.compare_exchange(
                used,
                used - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.slot_changed.notify_one();
                    return;
                }
                Err(actual) => used = actual,
            }
        }
        tracing::warn!("ignored unmatched process-local DSQL slot release");
    }

    fn used_slots(&self) -> usize {
        self.used_slots.load(Ordering::Acquire)
    }

    async fn shutdown(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        self.slot_changed.notify_waiters();
        if self.used_slots() != 0 {
            bail!(
                "process-local DSQL slot budget closed with {} physical slots still in use",
                self.used_slots()
            );
        }
        Ok(())
    }
}

/// Caller-owned monotonic deadline for embedded reservoir warmup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmupDeadline {
    at: Instant,
}

impl WarmupDeadline {
    /// Wrap an absolute process-monotonic startup deadline.
    pub const fn new(at: Instant) -> Self {
        Self { at }
    }

    /// Absolute process-monotonic instant at which warmup must stop.
    pub const fn instant(self) -> Instant {
        self.at
    }
}

#[derive(Debug)]
pub(crate) struct ReservoirEntry {
    /// The physical connection whose DSQL slot is currently reserved.
    pub(crate) connection: PgConnection,
    /// Creation time, used for lifetime retirement rather than checkout age.
    pub(crate) created_at: Instant,
    /// Per-connection lifetime after jitter was assigned at creation.
    pub(crate) max_lifetime: StdDuration,
    /// Set by a failed operation that left this connection unusable.
    pub(crate) broken: BrokenFlag,
}

impl ReservoirEntry {
    fn should_retire(&self, guard_window: StdDuration) -> bool {
        within_guard_window(self.created_at, self.max_lifetime, guard_window)
    }
}

#[derive(Debug)]
pub(crate) struct ReturnedConnection {
    /// Connection returned by a completed storage operation.
    pub(crate) entry: ReservoirEntry,
    /// Caller-set health flag. The return processor does not ping; bad-flagged
    /// connections are retired immediately.
    pub(crate) marked_bad: bool,
}

#[derive(Debug)]
struct PendingSlotCharge {
    slots: Option<Arc<dyn EmbeddedSlots>>,
}

impl PendingSlotCharge {
    fn new(slots: Arc<dyn EmbeddedSlots>) -> Self {
        Self { slots: Some(slots) }
    }

    fn transfer_to_connection(mut self) {
        self.slots.take();
    }
}

impl Drop for PendingSlotCharge {
    fn drop(&mut self) {
        if let Some(slots) = self.slots.take() {
            slots.release_slot();
        }
    }
}

#[derive(Debug)]
pub(crate) enum ReservoirError {
    Closed,
}

impl fmt::Display for ReservoirError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("DSQL reservoir is closed"),
        }
    }
}

impl StdError for ReservoirError {}

#[derive(Debug)]
pub(crate) struct EmbeddedReservoir {
    ready: async_channel::Receiver<ReservoirEntry>,
    return_tx: Mutex<Option<mpsc::UnboundedSender<ReturnedConnection>>>,
    slots: Arc<dyn EmbeddedSlots>,
    ledger: Ledger,
    /// Callers waiting in `checkout_wait`, so the refillers book at `Needed`.
    waiting: Arc<AtomicUsize>,
    ready_changed: Arc<Notify>,
    refiller_handles: Mutex<Vec<JoinHandle<()>>>,
    scanner_handle: Mutex<Option<JoinHandle<()>>>,
    return_processor_handle: Mutex<Option<JoinHandle<()>>>,
    config: ReservoirConfig,
}

impl EmbeddedReservoir {
    /// Start embedded refillers without exceeding the host startup deadline.
    ///
    /// Ordering is local in-flight permit, process-local slot, a booking from
    /// `ledger`, then physical connection. Any failure after slot reservation
    /// releases that reservation exactly once.
    pub(crate) async fn start_with_deadline(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        slots: Arc<dyn EmbeddedSlots>,
        ledger: Ledger,
        deadline: Instant,
    ) -> Result<Self> {
        config.validate()?;
        slots.validate().await?;
        let (ready_tx, ready) = async_channel::bounded(config.target_ready);
        let (return_tx, return_rx) = mpsc::unbounded_channel();
        let inflight = Arc::new(Semaphore::new(config.inflight_limit));
        let target_ready = Arc::new(AtomicUsize::new(config.target_ready));
        let waiting = Arc::new(AtomicUsize::new(0));
        let ready_changed = Arc::new(Notify::new());
        metrics::set_dsql_reservoir_target_connections(config.target_ready);
        metrics::set_dsql_reservoir_ready_connections(0);
        let refiller_handles = spawn_refillers(
            config.clone(),
            Arc::clone(&factory),
            ready_tx.clone(),
            Refilling {
                slots: Arc::clone(&slots),
                ledger: ledger.clone(),
                waiting: Arc::clone(&waiting),
            },
            Arc::clone(&inflight),
            Arc::clone(&target_ready),
            Arc::clone(&ready_changed),
        );
        let scanner_handle = spawn_scanner(
            config.clone(),
            ready_tx.clone(),
            ready.clone(),
            Arc::clone(&slots),
            Arc::clone(&target_ready),
        );
        let return_processor_handle =
            spawn_return_processor(config.clone(), ready_tx, return_rx, Arc::clone(&slots));
        let reservoir = Self {
            ready,
            return_tx: Mutex::new(Some(return_tx)),
            slots,
            ledger,
            waiting,
            ready_changed,
            refiller_handles: Mutex::new(refiller_handles),
            scanner_handle: Mutex::new(Some(scanner_handle)),
            return_processor_handle: Mutex::new(Some(return_processor_handle)),
            config,
        };
        if let Err(error) = reservoir.warmup_until(deadline).await {
            reservoir.begin_shutdown();
            let _ = reservoir.finish_shutdown().await;
            return Err(error);
        }
        Ok(reservoir)
    }

    /// Wait for the configured idle capacity within the remaining startup budget.
    async fn warmup_until(&self, deadline: Instant) -> Result<()> {
        while self.ready.len() < self.config.target_ready {
            let notified = self.ready_changed.notified();
            if self.ready.len() >= self.config.target_ready {
                break;
            }
            if self.ready.is_closed() {
                anyhow::bail!("DSQL connection reservoir closed during warmup");
            }
            let now = Instant::now();
            if now >= deadline {
                anyhow::bail!("timed out warming DSQL connection reservoir");
            }
            if tokio::time::timeout(deadline.saturating_duration_since(now), notified)
                .await
                .is_err()
            {
                anyhow::bail!("timed out warming DSQL connection reservoir");
            }
        }
        metrics::record_dsql_pool_connections_total(self.ready.len());
        metrics::set_dsql_reservoir_ready_connections(self.ready.len());
        Ok(())
    }

    /// Wait for a warm connection, returning promptly when shutdown closes admission.
    pub(crate) async fn checkout_wait(&self) -> Result<ReservoirEntry, ReservoirError> {
        loop {
            let _waiting = self.ready.is_empty().then(|| Waiting::start(&self.waiting));
            match self.ready.recv().await {
                // An operation that failed on this connection flagged it after
                // returning it; it never reaches another caller.
                Ok(entry) if entry.broken.is_set() => {
                    record_retirement(self.slots.as_ref(), "broken", entry.created_at.elapsed());
                }
                Ok(entry) => {
                    metrics::record_dsql_pool_connections_total(self.ready.len());
                    metrics::set_dsql_reservoir_ready_connections(self.ready.len());
                    return Ok(entry);
                }
                Err(_) => return Err(ReservoirError::Closed),
            }
        }
    }

    pub(crate) fn return_sender(&self) -> Option<mpsc::UnboundedSender<ReturnedConnection>> {
        self.return_tx
            .lock()
            .expect("DSQL reservoir return sender poisoned")
            .as_ref()
            .cloned()
    }

    pub(crate) fn slots(&self) -> Arc<dyn EmbeddedSlots> {
        Arc::clone(&self.slots)
    }

    pub(crate) fn ready_count(&self) -> usize {
        self.ready.len()
    }

    pub(crate) fn config(&self) -> &ReservoirConfig {
        &self.config
    }

    /// Close ready admission and retire every idle physical connection.
    pub(crate) fn begin_shutdown(&self) {
        self.ready.close();
        if let Ok(handles) = self.refiller_handles.lock() {
            for handle in handles.iter() {
                handle.abort();
            }
        }
        if let Ok(handle) = self.scanner_handle.lock()
            && let Some(handle) = handle.as_ref()
        {
            handle.abort();
        }
        if let Ok(mut sender) = self.return_tx.lock() {
            sender.take();
        }
        while let Ok(entry) = self.ready.try_recv() {
            record_retirement(self.slots.as_ref(), "shutdown", entry.created_at.elapsed());
        }
        self.ready_changed.notify_waiters();
        metrics::record_dsql_pool_connections_total(0);
        metrics::set_dsql_reservoir_ready_connections(0);
    }

    /// Abort return processing after a caller-owned shutdown deadline expires.
    pub(crate) fn abort_return_processing(&self) {
        if let Ok(handle) = self.return_processor_handle.lock()
            && let Some(handle) = handle.as_ref()
        {
            handle.abort();
        }
    }

    /// Join closed return processing, check every slot came back and leave
    /// the ledger.
    pub(crate) async fn finish_shutdown(&self) -> Result<()> {
        let refiller_handles = self
            .refiller_handles
            .lock()
            .map(|mut handles| std::mem::take(&mut *handles))
            .unwrap_or_default();
        for handle in refiller_handles {
            let _ = handle.await;
        }
        let scanner_handle = self
            .scanner_handle
            .lock()
            .ok()
            .and_then(|mut handle| handle.take());
        if let Some(handle) = scanner_handle {
            let _ = handle.await;
        }
        let return_processor_handle = self
            .return_processor_handle
            .lock()
            .ok()
            .and_then(|mut handle| handle.take());
        if let Some(handle) = return_processor_handle {
            let _ = handle.await;
        }
        self.ledger.leave().await;
        self.slots.shutdown().await
    }
}

impl Drop for EmbeddedReservoir {
    fn drop(&mut self) {
        self.ready.close();
        if let Ok(handles) = self.refiller_handles.get_mut() {
            for handle in handles.iter() {
                handle.abort();
            }
        }
        if let Ok(handle) = self.scanner_handle.get_mut()
            && let Some(handle) = handle.as_ref()
        {
            handle.abort();
        }
        if let Ok(handle) = self.return_processor_handle.get_mut()
            && let Some(handle) = handle.as_ref()
        {
            handle.abort();
        }
        while let Ok(entry) = self.ready.try_recv() {
            self.slots.release_slot();
            drop(entry);
        }
    }
}

/// What the refillers book through and count against.
#[derive(Clone, Debug)]
struct Refilling {
    slots: Arc<dyn EmbeddedSlots>,
    ledger: Ledger,
    waiting: Arc<AtomicUsize>,
}

/// Counts one caller waiting for a connection while it lives.
#[derive(Debug)]
struct Waiting(Arc<AtomicUsize>);

impl Waiting {
    fn start(waiting: &Arc<AtomicUsize>) -> Self {
        waiting.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(waiting))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn spawn_refillers(
    config: ReservoirConfig,
    factory: Arc<dyn PhysicalConnectionFactory>,
    ready_tx: async_channel::Sender<ReservoirEntry>,
    refilling: Refilling,
    inflight: Arc<Semaphore>,
    target_ready: Arc<AtomicUsize>,
    ready_changed: Arc<Notify>,
) -> Vec<JoinHandle<()>> {
    (0..config.inflight_limit)
        .map(|_| {
            tokio::spawn(refill_one_lane(
                config.clone(),
                Arc::clone(&factory),
                ready_tx.clone(),
                refilling.clone(),
                Arc::clone(&inflight),
                Arc::clone(&target_ready),
                Arc::clone(&ready_changed),
            ))
        })
        .collect()
}

/// One refiller lane: one connect at a time, each booked from the ledger.
///
/// It books at `Needed` while callers wait or while the pool holds fewer than
/// its starting connections, one per class, and at `Refill` otherwise. A
/// refusal from DSQL goes to the ledger, which pauses every connect until one
/// probe connects; any other failure frees the slot, and the next booking
/// tries again.
async fn refill_one_lane(
    config: ReservoirConfig,
    factory: Arc<dyn PhysicalConnectionFactory>,
    ready_tx: async_channel::Sender<ReservoirEntry>,
    refilling: Refilling,
    inflight: Arc<Semaphore>,
    target_ready: Arc<AtomicUsize>,
    ready_changed: Arc<Notify>,
) {
    let Refilling {
        slots,
        ledger,
        waiting,
    } = refilling;
    loop {
        while ready_tx.len() >= target_ready.load(Ordering::Acquire) {
            tokio::time::sleep(REFILLER_IDLE_INTERVAL).await;
        }
        let Ok(_inflight_guard) = Arc::clone(&inflight).acquire_owned().await else {
            return;
        };
        let Ok(()) = slots.acquire_slot().await else {
            metrics::record_dsql_reservoir_refill_error("slot_unavailable");
            tokio::time::sleep(StdDuration::from_secs(1)).await;
            continue;
        };
        // Cancellation can land while waiting for a booking, IAM, TCP, or the
        // ready channel. The pending RAII charge makes every such path release
        // exactly once; success explicitly transfers the charge to the
        // physical connection's reservoir entry.
        let slot_charge = PendingSlotCharge::new(Arc::clone(&slots));
        let refill_started = Instant::now();
        // The slot is used before the booking, so it never waits for
        // a slot while holding a booking of the cluster's rate.
        let priority = if waiting.load(Ordering::Acquire) > 0 || slots.used_slots() <= MIN_TARGET {
            Priority::Needed
        } else {
            Priority::Refill
        };
        let admission = match ledger.admit(priority).await {
            Ok(admission) => admission,
            Err(withheld) => {
                drop(slot_charge);
                tokio::time::sleep(withheld.retry_in.max(LEAST_RETRY)).await;
                continue;
            }
        };
        let create_started = Instant::now();
        let created = if admission.is_probe() {
            // One hung probe must not hold the pool's connects.
            tokio::time::timeout(PROBE_TIMEOUT, create_within_timeout(factory.as_ref())).await
        } else {
            Ok(create_within_timeout(factory.as_ref()).await)
        };
        match created {
            Ok(Ok(connection)) => {
                admission.succeeded().await;
                metrics::record_dsql_reservoir_connection_create_duration(create_started.elapsed());
                metrics::record_dsql_pool_connection_created();
                let entry = ReservoirEntry {
                    connection,
                    created_at: Instant::now(),
                    max_lifetime: assign_lifetime(&config),
                    broken: BrokenFlag::default(),
                };
                if ready_tx.send(entry).await.is_err() {
                    // Channel closure means shutdown won the race after the
                    // physical connection was created. Dropping the
                    // connection must also release its reserved slot.
                    metrics::record_dsql_reservoir_refill_error("ready_channel_closed");
                    metrics::record_dsql_reservoir_refill_duration(
                        OutcomeLabel::Failure,
                        refill_started.elapsed(),
                    );
                    return;
                }
                slot_charge.transfer_to_connection();
                metrics::record_dsql_pool_connections_total(ready_tx.len());
                metrics::set_dsql_reservoir_ready_connections(ready_tx.len());
                metrics::record_dsql_reservoir_refill_duration(
                    OutcomeLabel::Success,
                    refill_started.elapsed(),
                );
                ready_changed.notify_waiters();
            }
            Ok(Err(error)) => {
                metrics::record_dsql_reservoir_connection_create_duration(create_started.elapsed());
                metrics::record_dsql_reservoir_refill_error("factory");
                metrics::record_dsql_reservoir_refill_duration(
                    OutcomeLabel::Failure,
                    refill_started.elapsed(),
                );
                metrics::record_dsql_connection_error(error.kind());
                tracing::warn!(error = %error, "failed to create DSQL connection");
                drop(slot_charge);
                match error.refusal() {
                    Some(refusal) => {
                        let held = slots.used_slots().saturating_sub(1);
                        admission
                            .refused(refusal, u32::try_from(held).unwrap_or(u32::MAX))
                            .await;
                    }
                    // A probe dropped unanswered frees the probe.
                    None => drop(admission),
                }
            }
            Err(_elapsed) => {
                metrics::record_dsql_reservoir_refill_error("probe_timeout");
                drop(slot_charge);
                drop(admission);
            }
        }
    }
}

fn spawn_scanner(
    config: ReservoirConfig,
    ready_tx: async_channel::Sender<ReservoirEntry>,
    ready_rx: async_channel::Receiver<ReservoirEntry>,
    slots: Arc<dyn EmbeddedSlots>,
    target_ready: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let sleep_for = duration_or_default(config.scan_interval, SCAN_INTERVAL);
            tokio::time::sleep(sleep_for).await;

            let guard_window = duration_or_default(config.guard_window, GUARD_WINDOW);
            let batch_size = scan_budget(target_ready.load(Ordering::Acquire));
            let mut scanned = 0;
            while scanned < batch_size {
                match ready_rx.try_recv() {
                    Ok(entry) => {
                        scanned += 1;
                        if entry.broken.is_set() {
                            record_retirement(slots.as_ref(), "broken", entry.created_at.elapsed());
                        } else if entry.should_retire(guard_window) {
                            record_retirement(
                                slots.as_ref(),
                                "guard_window",
                                entry.created_at.elapsed(),
                            );
                        } else if ready_tx.try_send(entry).is_err() {
                            // The scanner took a healthy connection out of the
                            // ready queue. If it cannot put it back, it becomes
                            // the owner of the discard and must release the slot.
                            slots.release_slot();
                            metrics::record_dsql_pool_connection_retired("ready_channel_full");
                            metrics::set_dsql_reservoir_ready_connections(ready_tx.len());
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            metrics::record_dsql_pool_connections_total(ready_tx.len());
            metrics::set_dsql_reservoir_ready_connections(ready_tx.len());
        }
    })
}

fn spawn_return_processor(
    config: ReservoirConfig,
    ready_tx: async_channel::Sender<ReservoirEntry>,
    mut return_rx: mpsc::UnboundedReceiver<ReturnedConnection>,
    slots: Arc<dyn EmbeddedSlots>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let guard_window = duration_or_default(config.guard_window, GUARD_WINDOW);
        while let Some(returned) = return_rx.recv().await {
            let validate_started = Instant::now();
            let entry = returned.entry;
            if let Some(reason) = return_retirement_reason(
                returned.marked_bad,
                entry.broken.is_set(),
                entry.should_retire(guard_window),
            ) {
                metrics::record_dsql_reservoir_connection_validate_duration(
                    validate_started.elapsed(),
                );
                record_retirement(slots.as_ref(), reason, entry.created_at.elapsed());
                continue;
            }
            metrics::record_dsql_reservoir_connection_validate_duration(validate_started.elapsed());
            metrics::record_dsql_pool_connection_returned();
            if ready_tx.send(entry).await.is_err() {
                // The return processor is the last owner when the ready channel
                // is closed. Retire the connection instead of leaking capacity.
                slots.release_slot();
                metrics::record_dsql_pool_connection_retired("return_channel_closed");
                continue;
            }
            metrics::record_dsql_pool_connections_total(ready_tx.len());
            metrics::set_dsql_reservoir_ready_connections(ready_tx.len());
        }
    })
}

fn return_retirement_reason(
    marked_bad: bool,
    broken: bool,
    inside_guard_window: bool,
) -> Option<&'static str> {
    if marked_bad {
        Some("bad_flag")
    } else if broken {
        Some("broken")
    } else if inside_guard_window {
        Some("guard_window")
    } else {
        None
    }
}

fn record_retirement(slots: &dyn EmbeddedSlots, reason: &'static str, age: StdDuration) {
    metrics::record_dsql_reservoir_connection_age(reason, age);
    metrics::record_dsql_pool_connection_retired(reason);
    slots.release_slot();
}

pub(crate) fn within_guard_window(
    created_at: Instant,
    max_lifetime: StdDuration,
    guard_window: StdDuration,
) -> bool {
    // Saturating arithmetic treats already-expired connections as definitely
    // inside the guard window without panicking on clock skew or long pauses.
    created_at.elapsed().saturating_add(guard_window) >= max_lifetime
}

pub(crate) fn scan_budget(target_ready: usize) -> usize {
    (target_ready / 2).max(1)
}

fn duration_or_default(value: time::Duration, fallback: StdDuration) -> StdDuration {
    value.try_into().unwrap_or(fallback)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use anyhow::Result;
    use proptest::prelude::*;
    use time::Duration;

    use super::*;

    #[derive(Debug, Default)]
    struct FailingFactory {
        attempts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl PhysicalConnectionFactory for FailingFactory {
        async fn create_connection(
            &self,
        ) -> Result<PgConnection, crate::dsql::ConnectionFactoryError> {
            self.attempts.fetch_add(1, Ordering::AcqRel);
            Err(crate::dsql::ConnectionFactoryError::Connection(
                "injected connection failure".to_owned(),
            ))
        }
    }

    #[derive(Debug, Default)]
    struct RecordingSlots {
        events: Mutex<Vec<&'static str>>,
        used: AtomicUsize,
    }

    impl RecordingSlots {
        fn events(&self) -> Vec<&'static str> {
            self.events.lock().expect("recording slots").clone()
        }
    }

    #[async_trait::async_trait]
    impl EmbeddedSlots for RecordingSlots {
        async fn validate(&self) -> Result<()> {
            self.events
                .lock()
                .expect("recording slots")
                .push("validate");
            Ok(())
        }

        async fn acquire_slot(&self) -> Result<()> {
            self.events.lock().expect("recording slots").push("slot");
            self.used.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }

        fn release_slot(&self) {
            self.events.lock().expect("recording slots").push("release");
            self.used.fetch_sub(1, Ordering::AcqRel);
        }

        fn used_slots(&self) -> usize {
            self.used.load(Ordering::Acquire)
        }

        async fn shutdown(&self) -> Result<()> {
            self.events
                .lock()
                .expect("recording slots")
                .push("shutdown");
            anyhow::ensure!(self.used_slots() == 0, "slot leak");
            Ok(())
        }
    }

    proptest! {
        #[test]
        fn connection_lifetime_jitter_range(
            base_secs in 1u64..600,
            jitter_secs in 0u64..120,
            guard_secs in 1u64..60,
        ) {
            let config = ReservoirConfig {
                target_ready: 1,
                inflight_limit: 1,
                base_lifetime: Duration::seconds(i64::try_from(base_secs).unwrap()),
                lifetime_jitter: Duration::seconds(i64::try_from(jitter_secs).unwrap()),
                guard_window: Duration::seconds(i64::try_from(guard_secs).unwrap()),
                scan_interval: Duration::seconds(1),
            };
            prop_assume!(config.validate().is_ok());

            let lifetime = assign_lifetime(&config);
            prop_assert!(lifetime >= StdDuration::from_secs(base_secs));
            prop_assert!(lifetime <= StdDuration::from_secs(base_secs + jitter_secs));
        }

        #[test]
        fn lifetime_safety_against_token_ttl(
            base_secs in 1u64..600,
            jitter_secs in 0u64..120,
            guard_secs in 1u64..120,
        ) {
            let config = ReservoirConfig {
                target_ready: 1,
                inflight_limit: 1,
                base_lifetime: Duration::seconds(i64::try_from(base_secs).unwrap()),
                lifetime_jitter: Duration::seconds(i64::try_from(jitter_secs).unwrap()),
                guard_window: Duration::seconds(i64::try_from(guard_secs).unwrap()),
                scan_interval: Duration::seconds(1),
            };
            if config.validate().is_ok() {
                prop_assert!(base_secs + jitter_secs + guard_secs <= 55 * 60);
            }
        }

        #[test]
        fn scan_budget_is_bounded_by_half_target(target_ready in 1usize..500) {
            let budget = scan_budget(target_ready);
            prop_assert!(budget <= target_ready.max(2) / 2);
            prop_assert!(budget >= 1);
        }
    }

    #[test]
    fn embedded_lifetime_defaults_fit_dsqls_connection_duration() {
        assert_eq!(SCAN_INTERVAL, StdDuration::from_secs(1));
        let longest = super::super::reservoir::BASE_LIFETIME
            + super::super::reservoir::LIFETIME_JITTER
            + GUARD_WINDOW;
        assert!(longest + StdDuration::from_secs(5 * 60) <= StdDuration::from_secs(60 * 60));
    }

    #[test]
    fn guard_window_enforces_retirement_boundary() {
        let created_at = Instant::now() - StdDuration::from_secs(100);
        assert!(within_guard_window(
            created_at,
            StdDuration::from_secs(120),
            StdDuration::from_secs(25)
        ));
        assert!(!within_guard_window(
            created_at,
            StdDuration::from_secs(140),
            StdDuration::from_secs(25)
        ));
    }

    #[test]
    fn bad_returns_are_unconditionally_retired() {
        assert_eq!(
            return_retirement_reason(true, false, false),
            Some("bad_flag")
        );
        assert_eq!(return_retirement_reason(true, true, true), Some("bad_flag"));
        assert_eq!(return_retirement_reason(false, true, true), Some("broken"));
        assert_eq!(
            return_retirement_reason(false, false, true),
            Some("guard_window")
        );
        assert_eq!(return_retirement_reason(false, false, false), None);
    }

    #[tokio::test]
    async fn warmup_obeys_expired_caller_deadline_without_retry_sleep() {
        let factory = Arc::new(FailingFactory::default());
        let slots = Arc::new(RecordingSlots::default());
        let slots_trait: Arc<dyn EmbeddedSlots> = slots.clone();
        let result = EmbeddedReservoir::start_with_deadline(
            ReservoirConfig {
                target_ready: 1,
                inflight_limit: 1,
                ..ReservoirConfig::default()
            },
            factory.clone(),
            slots_trait,
            Ledger::alone_for_tests("embedded.dsql.test").await,
            Instant::now(),
        )
        .await;

        assert!(result.is_err());
        assert_eq!(factory.attempts.load(Ordering::Acquire), 0);
        assert_eq!(slots.used_slots(), 0);
        assert_eq!(slots.events(), vec!["validate", "shutdown"]);
    }

    // Warm-up checks the deadline on the real clock but waits for it on Tokio's.
    // Paused, Tokio's clock jumps ahead only once no task can run, so a deadline
    // that no scheduling stall can reach still ends warm-up promptly, and always
    // after the refiller's first attempt.
    #[tokio::test(start_paused = true)]
    async fn failed_creation_releases_one_slot_after_its_booking() {
        let factory = Arc::new(FailingFactory::default());
        let slots = Arc::new(RecordingSlots::default());
        let slots_trait: Arc<dyn EmbeddedSlots> = slots.clone();
        let result = EmbeddedReservoir::start_with_deadline(
            ReservoirConfig {
                target_ready: 1,
                inflight_limit: 1,
                ..ReservoirConfig::default()
            },
            factory.clone(),
            slots_trait,
            Ledger::alone_for_tests("embedded.dsql.test").await,
            Instant::now() + StdDuration::from_secs(10),
        )
        .await;

        assert!(result.is_err());
        assert_eq!(slots.used_slots(), 0);
        let events = slots.events();
        assert!(events.starts_with(&["validate", "slot", "release"]));
        assert_eq!(events.last(), Some(&"shutdown"));
        // A failure that is not a refusal costs the ledger nothing: the lane
        // books its next connect at the fleet's pace, not after a backoff.
        assert!(factory.attempts.load(Ordering::Acquire) > 1);
    }
}
