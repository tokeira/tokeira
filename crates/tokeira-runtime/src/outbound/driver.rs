//! Finite, fair discovery with admission before payload hydration.
//! Cursors and retry delays are disposable. Each home/kind finishes a captured
//! key range, including past failing records, then starts again at the beginning.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_clock::Clock;
use tokeira_kernel::{OperationKey, OperationKind};
use tokeira_storage::{
    IntentDescriptor, IntentKey, IntentKind, OperationRow, RunRepository, ScanBound, WriteFence,
};
use tokeira_types::ShardId;
use tokio::{
    task::{Id, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::{
    errors::NotShardOwner,
    shard::{ShardAcquisition, ShardOwner},
};

#[cfg(test)]
#[path = "driver_tests.rs"]
pub(crate) mod tests;

const MAX_IN_FLIGHT: usize = 32;
const MAX_PER_HOME: usize = 8;
pub(crate) const VISITS_PER_PASS: usize = 16;
// One descriptor per free home slot. A visit that skips work can
// spend the remainder on a second page. Even with only one slot per
// visit, a pass of sixteen visits needs at most 16 * 7 extra.
const ROWS_PER_VISIT: usize = MAX_PER_HOME;
const FOLLOW_ON_ALLOWANCE: usize = VISITS_PER_PASS * (ROWS_PER_VISIT - 1);
pub(crate) const RETRY_SLOTS: usize = 4096;
const TICK: Duration = Duration::from_millis(100);

#[derive(Clone, Debug)]
pub(crate) struct Attempt {
    pub(crate) acquisition: ShardAcquisition,
    pub(crate) fence: WriteFence,
    pub(crate) nexus_retry: Option<NexusRetry>,
}

// A worker can reply after the delivery future has completed. Its handle
// refers only to the acquisition that published it. Dropping that stream
// detaches even an unanswered route from the next owner's counters.
#[derive(Clone, Debug)]
pub(crate) struct NexusRetry {
    key: Key,
    reserved: Option<Arc<Mutex<Option<crate::circuit_breaker::Permit>>>>,
    wake: Option<Arc<tokio::sync::Notify>>,
    retries: Weak<Mutex<NexusRetries>>,
    stream: Stream,
    changed: Arc<ChangedStreams>,
}

// Replies can replace a timer while the driver is asleep. Coalesce all
// changes to a stream until its next wakeup. Never take a stream lock
// while holding this set, since a reply publishes under the stream lock.
#[derive(Debug, Default)]
struct ChangedStreams {
    pending: AtomicBool,
    streams: Mutex<BTreeSet<Stream>>,
}

impl ChangedStreams {
    fn mark(&self, stream: Stream) {
        self.streams
            .lock()
            .expect("changed stream lock poisoned")
            .insert(stream);
        self.pending.store(true, Ordering::Release);
    }

    fn take(&self) -> BTreeSet<Stream> {
        // Clear before taking the set so a concurrent update can only
        // cause a redundant refresh. An unchanged index needs no lock.
        if !self.pending.swap(false, Ordering::Acquire) {
            return BTreeSet::new();
        }
        std::mem::take(&mut *self.streams.lock().expect("changed stream lock poisoned"))
    }
}

#[derive(Debug, Default)]
struct NexusStream {
    cancel: CancellationToken,
    retries: Arc<Mutex<NexusRetries>>,
    next: Option<(Instant, Key)>,
    deferred: bool,
}

#[derive(Debug, Default)]
struct NexusRetries {
    // Only a complete scan clears the seen bits. A mark from a partial
    // scan abandoned on lease lapse survives the next complete scan.
    // Count distinct incarnations seen since the second most recent
    // complete scan ended, or since acquisition until two scans finish.
    gates: BTreeMap<Key, ConversionRetry>,
    // Reply holds have a due time too, but only a conversion retry
    // needs a targeted read.
    deadlines: BTreeSet<(Instant, Key)>,
}

#[derive(Debug)]
struct ConversionRetry {
    // At the limit only the stop write may retry, even if the diagnostic
    // is absent. Neither reply holds nor delivery depend on retaining text.
    failures: u32,
    // Keep the bounded diagnostic so a retried stop write can still log
    // the cause after the original reply has been dropped.
    stop_error: Option<Arc<str>>,
    due: Option<Instant>,
    after: PageStart,
    seen_in_scan: bool,
}

// With stock settings Temporal marks the task for the DLQ after 70
// unexpected errors and attempts the write on the next execution
// (service/history/queues/executable.go:574-581,613-623,367-384,402-421
// and common/dynamicconfig/constants.go:2860-2869 @ v1.32.0). Conversion
// leaves history unchanged. The counter lives on the acquisition and
// only the final stop is committed to the pending operation.
const MAX_CONVERSION_FAILURES: u32 = 70;

impl ConversionRetry {
    fn stop_pending(&self) -> bool {
        self.failures >= MAX_CONVERSION_FAILURES
    }
}

impl NexusStream {
    fn overrides(&self, key: Key) -> bool {
        !self.cancel.is_cancelled()
            && self
                .state()
                .gates
                .get(&key)
                .is_some_and(|gate| gate.due.is_some())
    }

    fn state(&self) -> std::sync::MutexGuard<'_, NexusRetries> {
        self.retries.lock().expect("Nexus retry lock poisoned")
    }
}

impl NexusRetries {
    fn finish_scan(&mut self) {
        // An insertion behind the cursor or beyond the captured bound
        // must survive until a complete scan has missed it.
        self.gates.retain(|key, gate| {
            if std::mem::take(&mut gate.seen_in_scan) {
                return true;
            }
            if let Some(due) = gate.due {
                self.deadlines.remove(&(due, *key));
            }
            false
        });
    }

    fn eligible(&self, key: Key, cooldown: Option<Instant>) -> bool {
        // A conversion retry supersedes the ordinary completion delay,
        // including the immediate retries before the first backoff.
        let gate = self.gates.get(&key);
        gate.and_then(|gate| gate.due)
            .or(cooldown)
            .is_none_or(|due| due <= Instant::now())
    }

    fn admit(&mut self, key: Key, after: PageStart) {
        let gate = self.gates.entry(key).or_insert(ConversionRetry {
            failures: 0,
            stop_error: None,
            due: None,
            after,
            seen_in_scan: true,
        });
        if let Some(due) = gate.due.take() {
            self.deadlines.remove(&(due, key));
        }
        gate.after = after;
    }

    fn consume_deadline(&mut self, key: Key) -> Option<PageStart> {
        let gate = self.gates.get(&key)?;
        // A late reply can replace the selected timer before the read.
        // Leave any newer deadline armed for its own turn.
        let due = gate.due?;
        (due <= Instant::now() && self.deadlines.remove(&(due, key))).then_some(gate.after)
    }
}

impl Attempt {
    pub(crate) fn take_reservation(&self) -> Option<crate::circuit_breaker::Permit> {
        self.nexus_retry
            .as_ref()?
            .reserved
            .as_ref()?
            .lock()
            .expect("breaker reservation")
            .take()
    }

    pub(crate) fn capture(owner: &Arc<RwLock<ShardOwner>>, home: ShardId) -> Option<Self> {
        let owner = owner.read().expect("shard owner lock poisoned");
        let acquisition = owner
            .acquisition(home)
            .filter(|a| owner.acquisition_active(a))?;
        let fence = owner.fence_at(home, acquisition.epoch);
        Some(Self {
            acquisition,
            fence,
            nexus_retry: None,
        })
    }

    /// A pending stop returns the failure count even if the diagnostic
    /// is absent. Only the stop write can retry, using the ordinary
    /// cooldown to avoid hot looping if storage is unavailable.
    pub(crate) fn nexus_stop(&self) -> Option<(u32, Option<Arc<str>>)> {
        let retry = self.nexus_retry.as_ref()?;
        let retries = retry.retries.upgrade()?;
        let state = retries.lock().expect("Nexus retry lock poisoned");
        let gate = state.gates.get(&retry.key)?;
        gate.stop_pending()
            .then(|| (gate.failures, gate.stop_error.clone()))
    }

    /// Return true when the caller must commit the stop. Earlier failures
    /// arm only an acquisition-local timer and leave the attempt unchanged.
    pub(crate) fn retry_nexus_conversion(
        &self,
        identities: &dyn tokeira_types::IdentitySource,
        error: &dyn std::fmt::Display,
    ) -> bool {
        if let Some(retry) = &self.nexus_retry
            // An accepted reply can finish conversion while renewal is
            // publishing a new deadline. Counting it authorizes no delivery.
            && !self.acquisition.cancel.is_cancelled()
            && let Some(retries) = retry.retries.upgrade()
        {
            let mut state = retries.lock().expect("Nexus retry lock poisoned");
            let NexusRetries { gates, deadlines } = &mut *state;
            let Some(gate) = gates.get_mut(&retry.key) else {
                return false;
            };
            if let Some(due) = gate.due.take() {
                deadlines.remove(&(due, retry.key));
            }
            retry.changed.mark(retry.stream);
            gate.failures = gate.failures.saturating_add(1);
            if gate.stop_pending() {
                gate.stop_error = Some(crate::nexus_conversion_diagnostic(error).into());
                return true;
            }
            let due =
                Instant::now() + crate::nexus::conversion_retry_delay(identities, gate.failures);
            gate.due = Some(due);
            deadlines.insert((due, retry.key));
            drop(state);
            if let Some(wake) = &retry.wake {
                wake.notify_one();
            }
        }
        false
    }

    // Consuming the route and classifying a reply straddle awaits. Hold
    // rediscovery until the original request deadline if that work is
    // interrupted. An explicit retry supersedes the hold.
    pub(crate) fn hold_nexus_reply(&self, until: Instant) {
        if let Some(retry) = &self.nexus_retry
            && let Some(retries) = retry.retries.upgrade()
        {
            let mut state = retries.lock().expect("Nexus retry lock poisoned");
            if let Some(gate) = state.gates.get_mut(&retry.key)
                && let Some(due) = gate.due.replace(until)
                && state.deadlines.remove(&(due, retry.key))
            {
                retry.changed.mark(retry.stream);
            }
        }
    }

    pub(crate) fn nexus_reply_pending(&self) -> bool {
        self.nexus_retry.as_ref().is_some_and(|retry| {
            retry.retries.upgrade().is_none_or(|retries| {
                let state = retries.lock().expect("Nexus retry lock poisoned");
                state
                    .gates
                    .get(&retry.key)
                    .is_none_or(|gate| gate.due.is_some() || gate.stop_pending())
            })
        })
    }

    pub(crate) fn validate(&self, owner: &Arc<RwLock<ShardOwner>>) -> Result<()> {
        if !owner
            .read()
            .expect("shard owner lock poisoned")
            .acquisition_active(&self.acquisition)
        {
            return Err(
                NotShardOwner::local(self.acquisition.shard_id, self.acquisition.epoch).into(),
            );
        }
        Ok(())
    }
}

/// A durable obligation whose executor owns its authoritative acknowledgement.
#[derive(Clone, Debug)]
pub(crate) enum Work {
    Operation(OperationRow),
    Intent(IntentDescriptor),
    Publication(tokeira_storage::PreparationToken),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Operation(OperationKey, i64, u32),
    Intent(IntentKey),
    Publication(uuid::Uuid),
}

impl Work {
    fn key(&self) -> Key {
        match self {
            Self::Operation(row) => Key::Operation(
                row.incarnation.key,
                row.incarnation.requested_event,
                row.incarnation.attempt,
            ),
            Self::Intent(row) => Key::Intent(row.key),
            Self::Publication(token) => Key::Publication(token.id),
        }
    }
}

#[async_trait]
pub(crate) trait Executor: Send + Sync + 'static {
    fn breakers(&self) -> Option<&crate::circuit_breaker::Breakers> {
        None
    }
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        None
    }
    fn operation_kinds(&self) -> &'static [OperationKind];
    fn accepts_intent(&self, kind: IntentKind) -> bool;
    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum StreamKind {
    Operation(OperationKind),
    Intent,
    Publication,
}
type Stream = (ShardId, StreamKind);

// A deadline read captures a fresh upper bound but resumes immediately before
// its row. It never changes the finite discovery cursor or the home rotation.
#[derive(Clone, Copy, Debug)]
enum PageStart {
    Operation(Option<OperationKey>),
    Intent(Option<IntentKey>),
    Publication(Option<uuid::Uuid>),
}

impl PageStart {
    fn after(work: &Work) -> Self {
        match work {
            Work::Operation(row) => Self::Operation(Some(row.incarnation.key)),
            Work::Intent(row) => Self::Intent(Some(row.key)),
            Work::Publication(token) => Self::Publication(Some(token.id)),
        }
    }

    fn cursor(self) -> Cursor {
        match self {
            Self::Operation(after) => Cursor::Operation {
                bound: ScanBound::Capture,
                after,
            },
            Self::Intent(after) => Cursor::Intent {
                bound: ScanBound::Capture,
                after,
            },
            Self::Publication(after) => Cursor::Publication {
                bound: ScanBound::Capture,
                after,
            },
        }
    }
}

enum Cursor {
    Publication {
        bound: ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
    },
    Operation {
        bound: ScanBound<OperationKey>,
        after: Option<OperationKey>,
    },
    Intent {
        bound: ScanBound<IntentKey>,
        after: Option<IntentKey>,
    },
}

impl Cursor {
    // A read ahead can outlive the last free slot. Preserve the captured
    // upper bound and resume just before the first unadmitted eligible key.
    fn resume(&mut self, preceding: PageStart) {
        match (self, preceding) {
            (Self::Operation { after, .. }, PageStart::Operation(key)) => *after = key,
            (Self::Intent { after, .. }, PageStart::Intent(key)) => *after = key,
            (Self::Publication { after, .. }, PageStart::Publication(key)) => *after = key,
            _ => unreachable!("predecessor came from this stream"),
        }
    }

    fn start(&self) -> PageStart {
        match self {
            Self::Operation { after, .. } => PageStart::Operation(*after),
            Self::Intent { after, .. } => PageStart::Intent(*after),
            Self::Publication { after, .. } => PageStart::Publication(*after),
        }
    }

    fn new(kind: StreamKind) -> Self {
        match kind {
            StreamKind::Operation(_) => Self::Operation {
                bound: ScanBound::Capture,
                after: None,
            },
            StreamKind::Intent => Self::Intent {
                bound: ScanBound::Capture,
                after: None,
            },
            StreamKind::Publication => Self::Publication {
                bound: ScanBound::Capture,
                after: None,
            },
        }
    }

    async fn page<R: RunRepository>(
        &mut self,
        repo: &R,
        stream: Stream,
        limit: usize,
    ) -> Result<Vec<Work>> {
        match self {
            Self::Publication { bound, after } => {
                let page = repo
                    .read_published_preparations(stream.0, *bound, *after, limit)
                    .await?;
                if let Some(last) = page.rows.last() {
                    *bound = ScanBound::Through(
                        page.through.expect("nonempty publication page has bound"),
                    );
                    *after = Some(last.id);
                } else {
                    *self = Self::new(StreamKind::Publication);
                }
                Ok(page.rows.into_iter().map(Work::Publication).collect())
            }
            Self::Operation { bound, after } => {
                let StreamKind::Operation(kind) = stream.1 else {
                    unreachable!("operation cursor has operation kind")
                };
                let page = repo
                    .read_operation_page(stream.0, kind, *bound, *after, limit)
                    .await?;
                if let Some(last) = page.rows.last() {
                    *bound =
                        ScanBound::Through(page.through.expect("nonempty page has finite bound"));
                    *after = Some(last.incarnation.key);
                } else {
                    *self = Self::new(stream.1);
                }
                Ok(page.rows.into_iter().map(Work::Operation).collect())
            }
            Self::Intent { bound, after } => {
                let page = repo
                    .read_intent_page(stream.0, *bound, *after, limit)
                    .await?;
                if let Some(last) = page.rows.last() {
                    *bound =
                        ScanBound::Through(page.through.expect("nonempty page has finite bound"));
                    *after = Some(last.key);
                } else {
                    *self = Self::new(StreamKind::Intent);
                }
                Ok(page.rows.into_iter().map(Work::Intent).collect())
            }
        }
    }
}

#[derive(Default)]
struct Discovery {
    streams: BTreeMap<Stream, (u64, Cursor)>,
    offsets: BTreeMap<ShardId, usize>,
    home: Option<ShardId>,
    within: usize,
    follow_on_remaining: usize,
}

impl Discovery {
    fn visit_budget(&self) -> usize {
        // Starting partway through a home at position i, a full circuit
        // would end at that same kind: the next rotation starts one kind
        // later and visits positions 1..=i. Leave that last visit for the
        // next pass so two reads never share a stream's follow-on budget.
        let distinct = self
            .streams
            .len()
            .saturating_sub(usize::from(self.within != 0));
        VISITS_PER_PASS.min(distinct)
    }

    fn refresh(&mut self, owner: &Arc<RwLock<ShardOwner>>, kinds: &[OperationKind]) {
        let active = {
            let owner = owner.read().expect("shard owner lock poisoned");
            owner
                .active_shards()
                .filter_map(|home| owner.acquisition(home).map(|a| (home, a.generation)))
                .collect::<BTreeMap<_, _>>()
        };
        self.offsets.retain(|home, _| active.contains_key(home));
        if self.home.is_some_and(|home| !active.contains_key(&home)) {
            // Keep the departed key so the next visit starts at its successor.
            self.within = 0;
        }
        self.streams
            .retain(|(home, _), (generation, _)| active.get(home) == Some(generation));
        for (home, generation) in active {
            self.offsets.entry(home).or_default();
            for kind in kinds
                .iter()
                .copied()
                .map(StreamKind::Operation)
                .chain([StreamKind::Intent, StreamKind::Publication])
            {
                self.streams
                    .entry((home, kind))
                    .or_insert_with(|| (generation, Cursor::new(kind)));
            }
        }
    }

    fn next(&mut self) -> Option<Stream> {
        // Walk homes in key order, and each home's kinds from its own offset,
        // wrapping within that home. Advance the offset only after all its kinds
        // have been visited; a short round carries on where it stopped. Every
        // stream is read once a cycle, and each kind takes its turn to read first
        // in its home, which takes the home's admission first. Nothing is reserved
        // for a kind. See spec/tla/42_outbound_discovery.tla, Rule = "home".
        if self.within == 0 {
            self.home = self
                .home
                .and_then(|last| {
                    self.offsets
                        .range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded))
                        .next()
                })
                .or_else(|| self.offsets.first_key_value())
                .map(|(&home, _)| home);
        }
        let home = self.home?;
        let offset = self
            .offsets
            .get_mut(&home)
            .expect("selected home is active");
        let mut streams = self
            .streams
            .keys()
            .filter(|(stream_home, _)| *stream_home == home);
        let count = streams.clone().count();
        let stream = *streams
            .nth((*offset + self.within) % count)
            .expect("active home has streams");
        self.within += 1;
        if self.within >= count {
            *offset = (*offset + 1) % count;
            self.within = 0;
        }
        Some(stream)
    }
}

#[derive(Clone, Copy)]
enum DiscoveryPass {
    Tick,
    Wake,
}

enum PageRead {
    Published(OperationRow),
    Discovery,
    FollowOn(usize),
    Targeted(Cursor),
    Conversion(Key),
}

#[derive(Debug)]
struct RowDeadline {
    // Compare authoritative due times across pages, without clock-conversion jitter.
    due_at: OffsetDateTime,
    due: Instant,
    after: PageStart,
}

#[derive(Debug)]
struct Retry {
    failures: u32,
    due: Instant,
    after: PageStart,
    stream: Stream,
    // A consumed gate is not retried at storage speed if its page misses the row.
    // The ordinary tick remains the backstop, and retains the failure count.
    pending: bool,
}

// Split the eviction order at the point where a cooldown needs a wakeup.
// A settled delivery always loses first. Otherwise the earlier of a
// consumed timer and a pending timer loses, regardless of home capacity.
#[derive(Default)]
struct Cooldowns {
    entries: BTreeMap<Key, Retry>,
    eviction: BTreeSet<(bool, Instant, Key)>,
    pending: BTreeMap<ShardId, BTreeSet<(Instant, Key)>>,
    first: BTreeSet<(Instant, Key, ShardId)>,
}

impl Cooldowns {
    fn index(&mut self, key: Key, retry: &Retry, insert: bool) {
        if !retry.pending {
            let entry = (retry.failures != 0, retry.due, key);
            if insert {
                self.eviction.insert(entry);
            } else {
                self.eviction.remove(&entry);
            }
            return;
        }
        // A saturated home may own every early timer. Index just its
        // minimum so selection skips at most MAX_IN_FLIGHT / MAX_PER_HOME
        // heads. Admission removes a key before it becomes busy.
        let home = retry.stream.0;
        let timers = self.pending.entry(home).or_default();
        if let Some(&(due, first)) = timers.first() {
            self.first.remove(&(due, first, home));
        }
        if insert {
            timers.insert((retry.due, key));
        } else {
            timers.remove(&(retry.due, key));
        }
        if let Some(&(due, first)) = timers.first() {
            self.first.insert((due, first, home));
        } else {
            self.pending.remove(&home);
        }
    }

    fn remove(&mut self, key: Key) -> Option<Retry> {
        let retry = self.entries.remove(&key)?;
        self.index(key, &retry, false);
        Some(retry)
    }

    fn insert(&mut self, key: Key, retry: Retry) {
        self.remove(key);
        if self.entries.len() == RETRY_SLOTS {
            let pending = self.first.first().map(|&(due, key, _)| (true, due, key));
            let (_, _, victim) = self
                .eviction
                .first()
                .copied()
                .into_iter()
                .chain(pending)
                .min()
                .expect("full cooldown index");
            self.remove(victim);
        }
        self.index(key, &retry, true);
        self.entries.insert(key, retry);
    }

    fn deadline(&self, available: impl Fn(ShardId) -> bool) -> Option<(Instant, DeadlineSource)> {
        self.first
            .iter()
            .find(|(_, _, home)| available(*home))
            .map(|&(due, key, _)| (due, DeadlineSource::Retry(key)))
    }

    fn consume(&mut self, key: Key) -> Option<(Stream, Cursor)> {
        let mut retry = self.remove(key)?;
        let target = (retry.stream, retry.after.cursor());
        retry.pending = false;
        self.insert(key, retry);
        Some(target)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum DeadlineSource {
    Row(Stream),
    Retry(Key),
    Conversion(Stream, Key),
}

/// One runtime-owned worker pool; shutdown cancels attempts, never obligations.
pub(super) async fn run<R: RunRepository + 'static, E: Executor>(
    repo: Arc<R>,
    executor: Arc<E>,
    owner: Arc<RwLock<ShardOwner>>,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
) {
    run_with_interval(repo, executor, owner, cancel, clock, TICK).await;
}

async fn run_with_interval<R: RunRepository + 'static, E: Executor>(
    repo: Arc<R>,
    executor: Arc<E>,
    owner: Arc<RwLock<ShardOwner>>,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
    interval: Duration,
) {
    let wakeup = executor.wakeup();
    let breakers = executor.breakers().cloned();
    let mut pass = OutboundPass::new(repo, executor, owner, cancel.clone(), clock, None);
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        pass.refresh_timers();
        let deadline = pass.deadline();
        let probe = breakers
            .as_ref()
            .and_then(|pool| pool.probe_delay(pass.clock.now()));
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(result) = pass.tasks.join_next_with_id(), if !pass.tasks.is_empty() => {
                pass.complete(result);
                continue;
            }
            _ = tick.tick() => pass.discover(DiscoveryPass::Tick).await,
            _ = async {
                if let Some(breakers) = &breakers {
                    if let Some(delay) = probe {
                        tokio::select! {
                            _ = breakers.wake.notified() => {},
                            _ = tokio::time::sleep(delay) => {},
                        }
                    } else {
                        breakers.wake.notified().await;
                    }
                } else { std::future::pending::<()>().await; }
            } => pass.deliver_ready().await,
            _ = async { if let Some(wakeup) = &wakeup { wakeup.notified().await; } else { std::future::pending::<()>().await; } } => pass.discover(DiscoveryPass::Wake).await,
            source = async {
                if let Some((due, source)) = deadline {
                    tokio::time::sleep_until(due).await;
                    source
                } else { std::future::pending::<DeadlineSource>().await }
            } => pass.read_deadline(source).await,
        }
    }
    pass.tasks.abort_all();
    while pass.tasks.join_next().await.is_some() {}
}

/// Retains finite discovery cursors, deadlines, retry gates and admitted attempts.
pub(crate) struct OutboundPass<R, E> {
    repo: Arc<R>,
    executor: Arc<E>,
    owner: Arc<RwLock<ShardOwner>>,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
    discovery: Discovery,
    tasks: JoinSet<Result<()>>,
    task_keys: HashMap<Id, (Key, Stream, PageStart, u32)>,
    home_in_flight: BTreeMap<ShardId, usize>,
    busy: BTreeSet<Key>,
    retry: Cooldowns,
    nexus: BTreeMap<Stream, NexusStream>,
    row_deadlines: BTreeMap<Stream, RowDeadline>,
    // One row timer and one conversion timer per stream, independent
    // of the number of operations or cooldowns on that stream.
    timers: BTreeSet<(Instant, DeadlineSource)>,
    changed: Arc<ChangedStreams>,
    shutdown: Option<crate::RuntimeShutdownHandle>,
}

impl<R: RunRepository + 'static, E: Executor> OutboundPass<R, E> {
    /// Keep retry gates and admission accounting with the attempts they constrain.
    pub(crate) fn new(
        repo: Arc<R>,
        executor: Arc<E>,
        owner: Arc<RwLock<ShardOwner>>,
        cancel: CancellationToken,
        clock: Arc<dyn Clock>,
        shutdown: Option<crate::RuntimeShutdownHandle>,
    ) -> Self {
        Self {
            repo,
            executor,
            owner,
            cancel,
            clock,
            discovery: Discovery::default(),
            tasks: JoinSet::new(),
            task_keys: HashMap::new(),
            home_in_flight: BTreeMap::new(),
            busy: BTreeSet::new(),
            retry: Cooldowns::default(),
            nexus: BTreeMap::new(),
            row_deadlines: BTreeMap::new(),
            timers: BTreeSet::new(),
            changed: Arc::default(),
            shutdown,
        }
    }

    fn refresh_timers(&mut self) {
        for stream in self.changed.take() {
            let Some(retries) = self.nexus.get_mut(&stream) else {
                continue;
            };
            if let Some((due, key)) = retries.next.take() {
                self.timers
                    .remove(&(due, DeadlineSource::Conversion(stream, key)));
            }
            // A conversion can be scheduled before its delivery finishes.
            // Only busy keys can precede the first usable timer, and
            // completion puts their stream back in the changed set.
            let mut deferred = false;
            let next = retries
                .state()
                .deadlines
                .iter()
                .find(|(_, key)| {
                    let busy = self.busy.contains(key);
                    deferred |= busy;
                    !busy
                })
                .copied();
            retries.deferred = deferred;
            if let Some((due, key)) = next {
                retries.next = next;
                if self.discovery.streams.contains_key(&stream) {
                    self.timers
                        .insert((due, DeadlineSource::Conversion(stream, key)));
                }
            }
        }
    }

    fn deadline(&self) -> Option<(Instant, DeadlineSource)> {
        if self.tasks.len() >= MAX_IN_FLIGHT {
            return None;
        }
        let available = |home| self.home_in_flight.get(&home).copied().unwrap_or(0) < MAX_PER_HOME;
        let timer = self
            .timers
            .iter()
            .copied()
            .find(|(_, source)| match source {
                DeadlineSource::Row(stream) => available(stream.0),
                DeadlineSource::Conversion(stream, _) => {
                    available(stream.0)
                        && self
                            .nexus
                            .get(stream)
                            .is_some_and(|state| !state.cancel.is_cancelled())
                }
                DeadlineSource::Retry(_) => unreachable!("cooldowns own their timers"),
            });
        timer
            .into_iter()
            .chain(self.retry.deadline(available))
            .min()
    }

    fn complete(&mut self, result: Result<(Id, Result<()>), tokio::task::JoinError>) {
        let Self {
            task_keys,
            home_in_flight,
            busy,
            retry,
            ..
        } = self;
        let (id, outcome) = match result {
            Ok((id, Ok(()))) => (id, "advanced"),
            Ok((id, Err(error))) if error.is::<crate::circuit_breaker::Blocked>() => {
                (id, "withheld")
            }
            Ok((id, Err(error))) => (
                id,
                match error.downcast_ref::<tokeira_storage::RecoveryError>() {
                    Some(
                        tokeira_storage::RecoveryError::LegacyState(_)
                        | tokeira_storage::RecoveryError::UnsupportedVersion { .. }
                        | tokeira_storage::RecoveryError::InvalidIdentity { .. }
                        | tokeira_storage::RecoveryError::InvalidPreparation(_),
                    ) => "blocked_by_data",
                    Some(tokeira_storage::RecoveryError::Obsolete) => "obsolete",
                    _ => "retrying",
                },
            ),
            Err(error) => (error.id(), "retrying"),
        };
        if outcome != "withheld" {
            crate::metrics::record_outbound_attempt(outcome);
        }
        let failed = outcome == "retrying" || outcome == "blocked_by_data";
        if let Some((key, stream, after, prior_failures)) = task_keys.remove(&id) {
            let home = stream.0;
            let count = home_in_flight
                .get_mut(&home)
                .expect("admitted home count exists");
            *count -= 1;
            if *count == 0 {
                home_in_flight.remove(&home);
            }
            busy.remove(&key);
            if self.nexus.get(&stream).is_some_and(|state| state.deferred) {
                self.changed.mark(stream);
            }
            // A first discovery may learn the destination only after a
            // source read. Its breaker owns the wake, with no retry charge.
            if outcome == "withheld" {
                return;
            }
            let failures = if failed {
                prior_failures.saturating_add(1).min(6)
            } else {
                0
            };
            let due = Instant::now() + Duration::from_secs(1 << failures);
            // Settled rows are normally gone. Retain their cooldown for
            // stale discovery snapshots, but leave any recheck to the tick.
            retry.insert(
                key,
                Retry {
                    failures,
                    stream,
                    due,
                    after,
                    // Record the ordinary delay even when conversion
                    // owns the wakeup. Eviction never needs a Nexus lock.
                    pending: failed
                        && !self
                            .nexus
                            .get(&stream)
                            .is_some_and(|state| state.overrides(key)),
                },
            );
            if failed {
                tracing::debug!("outbound attempt did not settle; committed obligation retained");
            }
        }
    }

    async fn read_deadline(&mut self, source: DeadlineSource) {
        let Self {
            row_deadlines,
            timers,
            nexus,
            retry,
            ..
        } = self;
        let target = match source {
            DeadlineSource::Row(stream) => row_deadlines.remove(&stream).map(|row| {
                timers.remove(&(row.due, DeadlineSource::Row(stream)));
                (stream, PageRead::Targeted(row.after.cursor()))
            }),
            DeadlineSource::Conversion(stream, key) => {
                // The lease may lapse between selecting this timer and
                // reading it. Unpublish it to avoid a spin, but consume
                // the underlying deadline only under active admission.
                if let Some((due, first)) = nexus.get(&stream).and_then(|state| state.next) {
                    timers.remove(&(due, DeadlineSource::Conversion(stream, first)));
                }
                Some((stream, PageRead::Conversion(key)))
            }
            DeadlineSource::Retry(key) => retry.consume(key).and_then(|(stream, cursor)| {
                // A worker may have installed a hold after completion.
                (!nexus.get(&stream).is_some_and(|state| state.overrides(key)))
                    .then_some((stream, PageRead::Targeted(cursor)))
            }),
        };
        if let Some((stream, read)) = target {
            self.read_page(stream, read).await;
        }
    }

    async fn discover(&mut self, pass: DiscoveryPass) {
        let Self {
            owner,
            executor,
            discovery,
            row_deadlines,
            timers,
            nexus,
            retry,
            ..
        } = self;
        discovery.refresh(owner, executor.operation_kinds());
        row_deadlines.retain(|stream, row| {
            let active = discovery.streams.contains_key(stream);
            if !active {
                timers.remove(&(row.due, DeadlineSource::Row(*stream)));
            }
            active
        });
        let departed = retry
            .entries
            .iter()
            .filter(|(_, entry)| !discovery.streams.contains_key(&entry.stream))
            .map(|(&key, _)| key)
            .collect::<Vec<_>>();
        for key in departed {
            retry.remove(key);
        }
        // Admission can stop while a renewal publishes its new deadline.
        // Only cancellation ends the acquisition (including replacement).
        nexus.retain(|stream, state| {
            let owned = !state.cancel.is_cancelled();
            if let Some((due, key)) = state.next {
                let timer = (due, DeadlineSource::Conversion(*stream, key));
                if owned && discovery.streams.contains_key(stream) {
                    timers.insert(timer);
                } else {
                    timers.remove(&timer);
                }
            }
            owned
        });

        self.deliver_ready().await;
        self.visit_streams(pass).await;
    }

    // A live commit has the descriptor in hand. It shares discovery's
    // admission limits but need not wait for a finite scan to wrap around.
    async fn deliver_ready(&mut self) {
        let Some(breakers) = self.executor.breakers().cloned() else {
            return;
        };
        let budget = ROWS_PER_VISIT.min(MAX_IN_FLIGHT - self.tasks.len());
        let rows = breakers.ready(self.clock.now(), budget, |row| {
            self.home_in_flight
                .get(&row.source_home)
                .copied()
                .unwrap_or(0)
                < MAX_PER_HOME
        });
        for row in rows {
            let stream = (
                row.source_home,
                StreamKind::Operation(row.incarnation.key.kind),
            );
            if Attempt::capture(&self.owner, row.source_home).is_none() {
                breakers.forget(row.incarnation.key.source_run, None);
                continue;
            }
            self.read_page(stream, PageRead::Published(row)).await;
        }
    }

    async fn visit_streams(&mut self, pass: DiscoveryPass) {
        // Wakes can use any balance the tick leaves, even when the same
        // homes always fall between ticks. A tick can spend it all.
        if matches!(pass, DiscoveryPass::Tick) {
            self.discovery.follow_on_remaining = FOLLOW_ON_ALLOWANCE;
        }
        let mut follow_ons = Vec::new();
        for _ in 0..self.discovery.visit_budget() {
            if self.tasks.len() >= MAX_IN_FLIGHT || self.cancel.is_cancelled() {
                break;
            }
            let Some(stream) = self.discovery.next() else {
                break;
            };
            if let Some(limit) = self.read_page(stream, PageRead::Discovery).await {
                follow_ons.push((stream, limit));
            }
        }
        // Skipped work must not put an extra storage round trip ahead
        // of another stream's first page or an already due deadline.
        for (stream, limit) in follow_ons {
            self.refresh_timers();
            if self.tasks.len() >= MAX_IN_FLIGHT
                || self.cancel.is_cancelled()
                || self.deadline().is_some_and(|(at, _)| at <= Instant::now())
            {
                break;
            }
            let limit = limit.min(self.discovery.follow_on_remaining);
            if limit == 0 {
                break;
            }
            self.read_page(stream, PageRead::FollowOn(limit)).await;
        }
    }

    // Recheck capacity because other streams get their first reads first.
    async fn read_page(&mut self, stream: Stream, read: PageRead) -> Option<usize> {
        let Self {
            repo,
            executor,
            owner,
            cancel,
            clock,
            discovery,
            tasks,
            task_keys,
            home_in_flight,
            busy,
            retry,
            nexus,
            row_deadlines,
            timers,
            changed,
            shutdown,
        } = self;
        let remaining =
            MAX_PER_HOME.saturating_sub(home_in_flight.get(&stream.0).copied().unwrap_or(0));
        if remaining == 0 {
            return None;
        }
        let attempt = Attempt::capture(owner, stream.0)?;
        let mut slots = remaining.min(MAX_IN_FLIGHT - tasks.len());
        let from_storage = !matches!(read, PageRead::Published(_));
        let first_page = matches!(read, PageRead::Discovery);
        let follow_on = matches!(read, PageRead::FollowOn(_));
        let scanning = first_page || follow_on;
        let limit = match read {
            PageRead::FollowOn(budget) => budget,
            _ => slots,
        };
        let mut targeted;
        let mut published = None;
        let cursor = match read {
            PageRead::Published(row) => {
                // If a conversion fails, a targeted retry must resume just
                // before this event, even without a previous descriptor.
                let mut previous = row.incarnation.key;
                previous.initiating_event = previous.initiating_event.saturating_sub(1);
                targeted = PageStart::Operation(Some(previous)).cursor();
                published = Some(row);
                &mut targeted
            }
            PageRead::Conversion(key) => {
                let state = nexus
                    .get(&stream)
                    .filter(|state| !state.cancel.is_cancelled())?;
                changed.mark(stream);
                targeted = state.state().consume_deadline(key)?.cursor();
                &mut targeted
            }
            PageRead::Targeted(cursor) => {
                targeted = cursor;
                &mut targeted
            }
            PageRead::Discovery | PageRead::FollowOn(_) => {
                &mut discovery
                    .streams
                    .get_mut(&stream)
                    .expect("selected stream exists")
                    .1
            }
        };
        let nexus_stream = matches!(
            stream.1,
            StreamKind::Operation(OperationKind::NexusStart | OperationKind::NexusCancel)
        );
        let mut preceding = cursor.start();
        let page = if let Some(row) = published {
            Ok(vec![Work::Operation(row)])
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                page = cursor.page(repo.as_ref(), stream, limit) => page,
            }
        };
        let Ok(page) = page else {
            // A failed targeted read consumes its gate. The tick retries
            // discovery, rather than spinning during a storage outage.
            tracing::warn!(
                home = stream.0.0,
                "outbound discovery failed; retrying a later scan"
            );
            return None;
        };
        if follow_on {
            // Even an empty page costs a storage round trip. Without a
            // minimum charge, wakes could repeat it until the next tick.
            let charge = page.len().max(1);
            debug_assert!(
                charge <= limit && limit <= discovery.follow_on_remaining,
                "the page fits the nonzero limit drawn from the remaining allowance"
            );
            discovery.follow_on_remaining = discovery.follow_on_remaining.saturating_sub(charge);
        } else if from_storage {
            // A direct publication has no pending-row observation.
            crate::metrics::record_outbound_pending(page.len());
        }
        let full_page = page.len() == limit;
        // A deadline read may race reacquisition between refreshes.
        // Detach old replies without discarding the ordinary cooldown.
        if nexus_stream
            && nexus
                .get(&stream)
                .is_some_and(|state| state.cancel.is_cancelled())
            && let Some((due, key)) = nexus.remove(&stream).and_then(|state| state.next)
        {
            timers.remove(&(due, DeadlineSource::Conversion(stream, key)));
        }
        if scanning
            && page.is_empty()
            && let Some(retries) = nexus.get(&stream)
        {
            retries.state().finish_scan();
            changed.mark(stream);
        }
        // One wall/monotonic anchor per page keeps equal due times tied in
        // key order. Per-row clock sampling could choose a later row and
        // leave earlier equal-deadline rows outside the targeted page.
        let observed_at = clock.now();
        let observed_instant = Instant::now();
        for work in page {
            let after = preceding;
            preceding = PageStart::after(&work);
            if matches!(&work, Work::Intent(row) if !executor.accepts_intent(row.key.kind)) {
                continue;
            }
            let key = work.key();
            if let Some(retries) = nexus.get(&stream)
                && let Some(gate) = retries.state().gates.get_mut(&key)
            {
                gate.seen_in_scan = true;
            }
            if let Work::Operation(row) = &work {
                let remaining = row.due_at - observed_at;
                if remaining.is_positive() {
                    // Discovery stays fair and bounded; remember a skipped
                    // row's timer without holding its payload or reserving admission.
                    // Nexus backoff tasks fire at NextAttemptScheduleTime
                    // (components/nexusoperations/statemachine.go:132,552 @ v1.32.0).
                    if let Ok(delay) = Duration::try_from(remaining)
                        && let Some(due) = observed_instant.checked_add(delay)
                        && row_deadlines
                            .get(&stream)
                            .is_none_or(|old| row.due_at < old.due_at)
                    {
                        if let Some(old) = row_deadlines.insert(
                            stream,
                            RowDeadline {
                                due_at: row.due_at,
                                due,
                                after,
                            },
                        ) {
                            timers.remove(&(old.due, DeadlineSource::Row(stream)));
                        }
                        timers.insert((due, DeadlineSource::Row(stream)));
                    }
                    continue;
                }
            }
            if busy.contains(&key) {
                continue;
            }
            let cooldown = retry.entries.get(&key).map(|retry| retry.due);
            let executor = executor.clone();
            let mut attempt = attempt.clone();
            if nexus_stream {
                let retries = nexus.entry(stream).or_insert_with(|| NexusStream {
                    cancel: attempt.acquisition.cancel.clone(),
                    ..Default::default()
                });
                let mut reserved = None;
                {
                    let mut state = retries.state();
                    if !state.eligible(key, cooldown) {
                        continue;
                    }
                    if slots == 0 {
                        cursor.resume(after);
                        return None;
                    }
                    if let (Some(pool), Work::Operation(row)) = (executor.breakers(), &work) {
                        match pool.before_load(row.incarnation, observed_at) {
                            Err(_) => continue,
                            Ok(permit) => reserved = permit.map(|p| Arc::new(Mutex::new(Some(p)))),
                        }
                    }
                    state.admit(key, after);
                    if retries.next.is_some_and(|(_, first)| first == key) {
                        changed.mark(stream);
                    }
                }
                attempt.nexus_retry = Some(NexusRetry {
                    key,
                    reserved,
                    wake: executor.wakeup(),
                    retries: Arc::downgrade(&retries.retries),
                    stream,
                    changed: changed.clone(),
                });
            } else if cooldown.is_some_and(|due| due > Instant::now()) {
                continue;
            } else if slots == 0 {
                cursor.resume(after);
                return None;
            }
            // The busy set fences rediscovery. Keep the count with the
            // attempt so eviction during delivery cannot reset backoff.
            let prior_failures = retry.remove(key).map_or(0, |retry| retry.failures);
            let token = cancel.clone();
            let span = tracing::info_span!("runtime.outbound", tokeira.home = stream.0.0, ?key);
            let future = async move {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => anyhow::bail!("outbound runtime stopped"),
                    _ = attempt.acquisition.cancel.cancelled() => anyhow::bail!("outbound acquisition cancelled"),
                    result = tokio::time::timeout(Duration::from_secs(60), executor.deliver(work, attempt.clone())) => result?,
                }
            }.instrument(span);
            let handle = if let Some(shutdown) = shutdown {
                shutdown.spawn_in(tasks, future)
            } else {
                tasks.spawn(future)
            };
            busy.insert(key);
            task_keys.insert(handle.id(), (key, stream, after, prior_failures));
            *home_in_flight.entry(stream.0).or_default() += 1;
            slots -= 1;
        }
        // If a full page left slots unused it necessarily skipped work,
        // regardless of whether a timer, a busy key or a gate held it back.
        (first_page && full_page && slots != 0 && limit < ROWS_PER_VISIT)
            .then_some(ROWS_PER_VISIT - limit)
    }

    /// Consume one completed attempt, due gate or fallback discovery iteration.
    #[cfg(feature = "test-support")]
    pub(crate) async fn advance(&mut self) {
        if let Some(result) = self.tasks.try_join_next_with_id() {
            self.complete(result);
        } else {
            self.refresh_timers();
            if let Some((_, source)) = self.deadline().filter(|(at, _)| *at <= Instant::now()) {
                self.read_deadline(source).await;
            } else {
                self.discover(DiscoveryPass::Tick).await;
            }
        }
    }

    /// Await admitted deliveries without starting another discovery iteration.
    #[cfg(feature = "test-support")]
    pub(crate) async fn join(&mut self) {
        while let Some(result) = self.tasks.join_next_with_id().await {
            self.complete(result);
        }
    }
}
