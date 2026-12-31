//! Finite, fair discovery with admission before payload hydration.
//! Cursors and retry delays are disposable. Each home/kind finishes a captured
//! key range, including past failing records, then starts again at the beginning.
//!
//! A home/kind without a row rests: it is read when a commit has written into it, and
//! otherwise for safety only. Everything that one has to do is a row, also what waits for
//! its next attempt, for a place or for a shard, so none of that can be left behind. Only
//! the shard's owner writes these rows, so this holds in a fleet too.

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
use tokeira_clock::{Clock, look_times::LookTimes};
use tokeira_kernel::{OperationKey, OperationKind};
use tokeira_observability::{BackgroundLoopLabel, LoopPart};
use tokeira_storage::{
    IntentDescriptor, IntentKey, IntentKind, OperationRow, OutgoingStream, RunRepository,
    ScanBound, StoreWakes, WriteFence,
};
use tokeira_types::ShardId;
use tokio::{
    sync::watch,
    task::{Id, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use super::{
    announced::Announced,
    delivery::{UnmovedShards, WaitsForShard},
};
use crate::{
    errors::NotShardOwner,
    nexus::{MAX_CONVERSION_FAILURES, NoPlace, WorkerCallPlace},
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
pub(crate) const RETRY_SLOTS: usize = 4096;
// The places that work may take before its turn: what commits have announced, and what a
// read out of turn finds. The order keeps the rest, in all and in each home. Otherwise steady
// new work could take every place that becomes free, and a row that only the order comes to,
// such as one from before a restart, would never go. Both take from the same six of a home.
// With six for each they could fill it, and a stream whose turn comes would find none. They
// leave two and not more, because announced work should go out at once. While a stream is
// short of places, no stream of its home is read before its turn, itself included. A home at
// rest has no stream in the order that could want a place, so a read may take all eight there,
// but of the 24 like any other.
const EARLY_IN_FLIGHT: usize = 24;
const EARLY_PER_HOME: usize = 6;
/// How far apart the rounds over the streams begin. Two things bring the next one forward: a
/// commit if every stream rests and there is room to read its own, and a free place that a
/// stream was short of ([`CLOSEST`]). In each round the driver also takes note of the shards
/// that came or went, which asks the store nothing.
const TICK: Duration = Duration::from_millis(100);
/// How close to the last round the next one may begin that takes up a free place for a stream
/// that was short of places.
///
/// Attempts can end at once, so without a distance the driver would do nothing but rounds until
/// the stream has no row left. With this one they come ten times as fast as the ticks at most.
/// The order then comes to each of the 256 streams of 32 homes every 160 ms, and a node with
/// only one home reads a stream with work no more than a hundred times a second.
const CLOSEST: Duration = Duration::from_millis(10);
// After a failed read for one row. The driver reads one page at a time, so during an
// outage many such rows can't flood storage.
const READ_AGAIN: Duration = Duration::from_secs(1);

/// How long one attempt may take. A peer has its own shorter deadline.
const ATTEMPT_WITHIN: Duration = Duration::from_secs(60);

/// Over how long the work is spread that waited for a shard, once the shard has
/// moved. A node of a small fleet can own hundreds of sending shards that all
/// waited for the same one. In one second their reads don't come at once, and
/// the work is still tried within five seconds of the move. Whoever follows the
/// upgrade looks two seconds later at the latest, and the store may take two for
/// its answer. This is the fifth.
///
/// A store that is slower than that gets five seconds for each look. The look
/// that was under way at the move doesn't show it yet, so if that one takes five
/// and the next one too, the work is tried within eleven. Each look that fails
/// adds up to five more. Until one gets through nothing is released, and the work
/// keeps its own waits of at most 64 seconds.
///
/// The driver then reads the due work from the store before it tries, which this
/// sum leaves out, and it tries a few pieces at a time.
///
/// All of this is for the first try. The new owner may still be recovering the
/// shard, and refuses work until it is done. The waits then double from two
/// seconds on, so the work waits about as long again as the recovery took, and
/// no longer.
const RELEASE_SPREAD: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
pub(crate) struct Attempt {
    pub(crate) acquisition: ShardAcquisition,
    pub(crate) fence: WriteFence,
    pub(crate) nexus_retry: Option<NexusRetry>,
    /// Held until the worker has answered or its time is over.
    pub(crate) place: Option<Arc<WorkerCallPlace>>,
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
    // The endpoint had no place when the row was last looked at. While that lasts,
    // the row costs no read of its run and no delivery slot.
    no_place: Option<NoPlace>,
}

impl ConversionRetry {
    fn stop_pending(&self) -> bool {
        self.failures >= MAX_CONVERSION_FAILURES
    }

    fn waits_for_place(&self) -> bool {
        self.no_place.as_ref().is_some_and(NoPlace::lasts)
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
        if gate.is_some_and(ConversionRetry::waits_for_place) {
            return false;
        }
        gate.and_then(|gate| gate.due)
            .or(cooldown)
            .is_none_or(|due| due <= Instant::now())
    }

    /// Admit a row, with a place if it waited for one. `None` means that the place that
    /// had become free is taken again.
    fn admit(&mut self, key: Key, after: PageStart) -> Option<Option<Arc<WorkerCallPlace>>> {
        let gate = self.gates.entry(key).or_insert(ConversionRetry {
            failures: 0,
            stop_error: None,
            due: None,
            after,
            seen_in_scan: true,
            no_place: None,
        });
        let place = match &gate.no_place {
            Some(full) => Some(Arc::new(full.take()?)),
            None => None,
        };
        gate.no_place = None;
        if let Some(due) = gate.due.take() {
            self.deadlines.remove(&(due, key));
        }
        gate.after = after;
        Some(place)
    }

    /// Have the row read at `at`, whatever was planned for it before.
    fn arm(&mut self, key: Key, at: Instant) {
        let Some(gate) = self.gates.get_mut(&key) else {
            return;
        };
        if let Some(due) = gate.due.replace(at) {
            self.deadlines.remove(&(due, key));
        }
        self.deadlines.insert((at, key));
        if let Key::Operation(id, ..) = key {
            gate.after = PageStart::just_before(id);
        }
    }

    fn is_armed(&self, key: Key) -> bool {
        self.gates
            .get(&key)
            .and_then(|gate| gate.due)
            .is_some_and(|due| self.deadlines.contains(&(due, key)))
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
            place: None,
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

    /// Read the row again at `at`, when a worker's time to answer is over, and pass
    /// over it until then. The scan alone could come minutes later, behind thousands of
    /// other rows.
    pub(crate) fn wake_at(&self, at: Instant) {
        if let Some(retry) = &self.nexus_retry
            && let Some(retries) = retry.retries.upgrade()
        {
            retries
                .lock()
                .expect("Nexus retry lock poisoned")
                .arm(retry.key, at);
            retry.changed.mark(retry.stream);
            if let Some(wake) = &retry.wake {
                wake.notify_one();
            }
        }
    }

    /// Whether the driver has met the row since its last full scan but one began. If not,
    /// the row is gone, or no driver sent this attempt.
    pub(crate) fn row_is_known(&self) -> bool {
        self.nexus_retry.as_ref().is_some_and(|retry| {
            retry.retries.upgrade().is_some_and(|retries| {
                retries
                    .lock()
                    .expect("Nexus retry lock poisoned")
                    .gates
                    .contains_key(&retry.key)
            })
        })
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
pub enum Work {
    /// What an open run has asked for and has no answer to yet.
    Operation(OperationRow),
    /// What a closed run still owes.
    Intent(IntentDescriptor),
    /// A published run whose bookkeeping isn't finished.
    Publication(tokeira_storage::PreparationToken),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Operation(OperationKey, i64, u32),
    Intent(IntentKey),
    Publication(uuid::Uuid),
}

impl Key {
    fn of_operation(row: &OperationRow) -> Self {
        Self::Operation(
            row.incarnation.key,
            row.incarnation.requested_event,
            row.incarnation.attempt,
        )
    }
}

impl Work {
    fn key(&self) -> Key {
        match self {
            Self::Operation(row) => Key::of_operation(row),
            Self::Intent(row) => Key::Intent(row.key),
            Self::Publication(token) => Key::Publication(token.id),
        }
    }

    /// The home that owes it.
    pub(super) fn home(&self) -> ShardId {
        self.stream().0
    }

    fn stream(&self) -> Stream {
        match self {
            Self::Operation(row) => (
                row.source_home,
                StreamKind::Operation(row.incarnation.key.kind),
            ),
            Self::Intent(row) => (row.source_home, StreamKind::Intent),
            Self::Publication(token) => (token.home, StreamKind::Publication),
        }
    }
}

#[async_trait]
pub(crate) trait Executor: Send + Sync + 'static {
    fn breakers(&self) -> Option<&crate::circuit_breaker::Breakers> {
        None
    }
    /// What an attempt notifies once it has set a timer for its row. It can do so when the
    /// delivery is over, and the driver may be asleep then.
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        None
    }
    fn announced(&self) -> Option<&Arc<Announced>> {
        None
    }
    fn unmoved_shards(&self) -> Option<&UnmovedShards> {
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

impl From<OutgoingStream> for StreamKind {
    fn from(stream: OutgoingStream) -> Self {
        match stream {
            OutgoingStream::Operation(kind) => Self::Operation(kind),
            OutgoingStream::Intent => Self::Intent,
            OutgoingStream::Publication => Self::Publication,
        }
    }
}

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

    /// A read from here has the operation's row first. Behind the row's neighbour there
    /// may be new rows by now, enough to fill the page.
    fn just_before(id: OperationKey) -> Self {
        Self::Operation(Some(OperationKey {
            initiating_event: id.initiating_event - 1,
            ..id
        }))
    }

    /// The same for what a closed run owes. Kinds follow each other in the key, so the
    /// key before a kind's first row is the last one that the kind before it can have.
    fn just_before_intent(mut id: IntentKey) -> Self {
        if let Some(ordinal) = id.ordinal.checked_sub(1) {
            id.ordinal = ordinal;
        } else {
            id.ordinal = u32::MAX;
            id.kind = match id.kind {
                IntentKind::ParentClose => {
                    // A run closes after its start, so its close is never the first
                    // transition.
                    id.close_seq.0 = id.close_seq.0.saturating_sub(1);
                    IntentKind::CloseBatch
                }
                IntentKind::ChildResult => IntentKind::ParentClose,
                IntentKind::Successor => IntentKind::ChildResult,
                IntentKind::ChildRelease => IntentKind::Successor,
                IntentKind::CloseBatch => IntentKind::ChildRelease,
            };
        }
        Self::Intent(Some(id))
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

    /// Whether the next page is the first of a new scan. One that resumes before the first
    /// row isn't: it says nothing of the rows behind the bound that it has captured.
    fn begins_scan(&self) -> bool {
        matches!(
            self,
            Self::Operation {
                bound: ScanBound::Capture,
                after: None
            } | Self::Intent {
                bound: ScanBound::Capture,
                after: None
            } | Self::Publication {
                bound: ScanBound::Capture,
                after: None
            }
        )
    }

    /// Whether a scan has begun and has rows left to read.
    fn is_under_way(&self) -> bool {
        !self.begins_scan() && !self.is_through()
    }

    /// Whether every row has been read that was there as the scan began.
    fn is_through(&self) -> bool {
        match self {
            Self::Operation {
                bound: ScanBound::Through(last),
                after,
            } => *after == Some(*last),
            Self::Intent {
                bound: ScanBound::Through(last),
                after,
            } => *after == Some(*last),
            Self::Publication {
                bound: ScanBound::Through(last),
                after,
            } => *after == Some(*last),
            _ => false,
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

/// Whether a stream had the places it needed when it was last visited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Places {
    Enough,
    /// It needed more, and its home had no other for it.
    HomeFull,
    /// It needed more, and its home had some, but all homes together had none left.
    AllFull,
    /// It needed more, and an attempt has settled since that gave up a place which it can
    /// take. One that failed isn't enough. The next rows of the stream may well need what this
    /// one didn't get, such as a peer that answers, so they come no sooner than at its turn.
    Freed,
}

/// How far the scan of a stream has come, and when the stream is read again.
struct StreamScan {
    /// The acquisition of the home that it belongs to.
    generation: u64,
    cursor: Cursor,
    /// A stream with a row is due whenever the order comes to it, which is once in a circle
    /// over all streams.
    times: LookTimes<Instant>,
    /// The round that visited it last, or when it came if none has.
    visited: Instant,
    /// Since when it can have a row that no scan has looked for: a commit wrote into it after
    /// its last scan had begun.
    named: Option<Instant>,
    /// Whether the scan that began last looks for such a row. Until it has ended, the row can
    /// be on each of its pages.
    searches: bool,
    /// Whether the last page of its scan couldn't be read, the first of a visit or the second,
    /// because the store failed or the shard has lapsed.
    unread: bool,
    places: Places,
    part: LoopPart,
}

impl StreamScan {
    /// A stream that nobody has read yet, so it is due.
    fn new(generation: u64, kind: StreamKind) -> Self {
        let now = Instant::now();
        Self {
            generation,
            cursor: Cursor::new(kind),
            times: LookTimes::new(TICK, Duration::ZERO, now),
            visited: now,
            named: None,
            searches: false,
            unread: false,
            places: Places::Enough,
            part: LoopPart::new(BackgroundLoopLabel::Outgoing),
        }
    }

    /// Take note of whether the page was read, and whether it had the places it needed.
    /// `home_full` says whether its home has none left now for such a read.
    fn note_page(&mut self, page: &Page, home_full: bool) {
        self.unread = matches!(page, Page::Unread);
        self.places = match page {
            Page::Left | Page::NoPlace if home_full => Places::HomeFull,
            Page::Left | Page::NoPlace => Places::AllFull,
            Page::Empty | Page::Read => Places::Enough,
            // The second page of this round will tell. A long stream has one at each visit. If
            // it counted as short until then, no other of its home would be read before its
            // turn for as long as commits have the long one read in each round.
            Page::More(_) => self.places,
            // This says nothing about the rows. But no round may come sooner for a store that
            // doesn't answer.
            Page::Unread if self.places == Places::Freed => Places::HomeFull,
            Page::Unread => self.places,
        };
    }

    /// Since when it waits to be read in a round that began at `round`, if it may be read out
    /// of turn. `pace` is how far apart the rounds are.
    ///
    /// A stream with work has its turn for the rows that it had. In between it is read only
    /// after a commit, until a scan that began after the commit has ended. So one wake-up costs
    /// the pages of two scans at most. A commit without an answer counts as another one as soon
    /// as the last visit is a `pace` ago, so the visits go on until it is over. There is no more
    /// than one in each `pace`, also while rounds follow each other faster for a backlog.
    ///
    /// After a failure the stream has only its turns until one of them reads it. The scan then
    /// goes on where it was, so nothing that a commit asked for is lost.
    fn waits_out_of_turn(&self, round: Instant, pace: Duration) -> Option<Instant> {
        if self.times.rests() {
            return Some(self.times.next());
        }
        // Of a stream with work this is the round that read it last.
        let last = self.times.next();
        if self.unread || last + pace > round {
            return None;
        }
        if self.searches && self.cursor.is_under_way() {
            return Some(last);
        }
        // It has had a visit since then if the commit came during a scan. Counted from the
        // commit it would come before all others until that scan is over.
        self.named.map(|named| named.max(last))
    }
}

#[derive(Default)]
struct Discovery {
    streams: BTreeMap<Stream, StreamScan>,
    offsets: BTreeMap<ShardId, usize>,
    home: Option<ShardId>,
    within: usize,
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
            .retain(|(home, _), scan| active.get(home) == Some(&scan.generation));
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
                    .or_insert_with(|| StreamScan::new(generation, kind));
            }
        }
    }

    /// The homes with a stream that doesn't rest.
    fn homes_at_work(&self) -> BTreeSet<ShardId> {
        let at_work = self.streams.iter().filter(|(_, scan)| !scan.times.rests());
        at_work.map(|((home, _), _)| *home).collect()
    }

    /// The homes with a stream that needs more places than it has had.
    fn homes_short_of_places(&self) -> BTreeSet<ShardId> {
        let all = self.streams.iter();
        let short = all.filter(|(_, scan)| scan.places != Places::Enough);
        short.map(|((home, _), _)| *home).collect()
    }

    /// An attempt of `home` has settled and gave up its place.
    fn place_freed(&mut self, home: ShardId) {
        for ((of, _), scan) in &mut self.streams {
            let takes_it = match scan.places {
                Places::HomeFull => *of == home,
                Places::AllFull => true,
                Places::Enough | Places::Freed => false,
            };
            if takes_it {
                scan.places = Places::Freed;
            }
        }
    }

    /// Whether a stream can go on that was short of places. `has_place` says of a home whether
    /// one is still free there. Other work can have taken it since.
    fn is_called_by_free_place(&self, has_place: impl Fn(ShardId) -> bool) -> bool {
        let mut all = self.streams.iter();
        all.any(|((home, _), scan)| scan.places == Places::Freed && has_place(*home))
    }

    /// Whether every stream rests, and a commit has written into one since its last read whose
    /// home has a place.
    fn is_called_from_rest(&self, has_place: impl Fn(ShardId) -> bool) -> bool {
        let mut all = self.streams.iter();
        all.any(|((home, _), scan)| scan.named.is_some() && has_place(*home))
            && self.streams.values().all(|scan| scan.times.rests())
    }

    /// The next stream to read in a round that has read those of `read`, and whether it is out
    /// of turn. `places` is how far the round may still go on in the order, `spare` says of a
    /// home whether one of its streams may be read out of turn, and `waits` since when a stream
    /// waits for that.
    ///
    /// Streams in the order come first. The order goes on at the same speed whether they are
    /// due or not, so one with work has its turn once in a full circle, no sooner and no later,
    /// however often it or others are read in between. What the round has left goes to those
    /// at rest that are due and to those with work that a commit has written into, the longest
    /// waiting first. If there are too many, or if their homes have nothing to spare, the order
    /// still comes to each within one circle.
    ///
    /// A stream that wakes up again after its read waits for the next round. Otherwise one
    /// that is written to all the time could take every read that is left.
    fn next_due(
        &mut self,
        places: &mut usize,
        read: &BTreeSet<Stream>,
        spare: impl Fn(ShardId) -> bool,
        waits: impl Fn(&StreamScan) -> Option<Instant>,
        now: Instant,
    ) -> Option<(Stream, bool)> {
        while *places > 0 {
            *places -= 1;
            let stream = self.next()?;
            if self.streams[&stream].times.next() <= now {
                return Some((stream, false));
            }
        }
        self.streams
            .iter()
            .filter(|(stream, _)| !read.contains(stream) && spare(stream.0))
            .filter_map(|(stream, scan)| Some((waits(scan)?, *stream)))
            .min()
            .filter(|(since, _)| *since <= now)
            .map(|(_, stream)| (stream, true))
    }

    /// The scan of a stream that this round has chosen. Only a refresh takes streams away.
    fn scan(&mut self, stream: Stream) -> &mut StreamScan {
        self.streams
            .get_mut(&stream)
            .expect("selected stream exists")
    }

    /// What counts a read for one row of the stream, which leaves its scan alone.
    fn part(&self, stream: Stream) -> Option<&LoopPart> {
        self.streams.get(&stream).map(|scan| &scan.part)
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

/// What came of a look at a page.
enum Page {
    /// The stream has no row at all.
    Empty,
    Read,
    /// The places ran out, and rows are left for the next page.
    Left,
    /// It was full of rows to pass over. So many more may be read in this pass.
    More(usize),
    /// Nothing was read, because the home had no free place for this read.
    NoPlace,
    /// Storage failed, or the shard has lapsed.
    Unread,
}

enum PageRead {
    /// A row in hand, from the commit that wrote it. This reads nothing.
    Published(Work),
    /// The next page of the stream's scan.
    Discovery(Share),
    /// A second page after that one, for up to so many rows.
    FollowOn(usize, Share),
    Targeted(Cursor),
    Conversion(Key),
}

/// The places that a read of a stream's scan may take.
#[derive(Clone, Copy)]
struct Share {
    /// Whether the read comes before the stream's turn. What it finds then counts with the
    /// announced work, for which there are [`EARLY_IN_FLIGHT`] places in all homes together.
    early: bool,
    /// How many places of the home may be taken after it.
    of_home: usize,
}

impl Share {
    const IN_TURN: Self = Self {
        early: false,
        of_home: MAX_PER_HOME,
    };

    /// Before the stream's turn. In a home at rest no other stream waits for a place.
    fn early(home_at_work: bool) -> Self {
        let of_home = if home_at_work {
            EARLY_PER_HOME
        } else {
            MAX_PER_HOME
        };
        Self {
            early: true,
            of_home,
        }
    }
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
    // The shard whose owner the attempt didn't get past, or an earlier one if this
    // one failed without naming any. It has no index: a release goes through the
    // whole map, but only when a shard has moved.
    waits_for: Option<ShardId>,
}

impl Retry {
    /// Whether the last attempt settled the work, so that the delay only keeps an old
    /// look at the store from bringing it back.
    fn settled(&self) -> bool {
        self.failures == 0 && !self.pending
    }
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

    /// Let the work start afresh that waited for one of `moved`, and return how
    /// much there was. A piece whose own gate is `overridden` keeps that gate.
    fn release(
        &mut self,
        moved: &BTreeSet<ShardId>,
        now: Instant,
        overridden: impl Fn(Stream, Key) -> bool,
    ) -> usize {
        let waited = self
            .entries
            .iter()
            .filter(|(_, retry)| retry.waits_for.is_some_and(|shard| moved.contains(&shard)))
            .map(|(&key, _)| key)
            .collect::<Vec<_>>();
        for &key in &waited {
            // Out and in again: the indexes go by what changes here.
            let mut retry = self.remove(key).expect("the key was just listed");
            retry.failures = 0;
            retry.due = retry.due.min(now + release_offset(retry.stream.0));
            retry.pending = !overridden(retry.stream, key);
            self.insert(key, retry);
        }
        waited.len()
    }
}

/// How long after the release of a shard the work of this sending shard is due.
///
/// It is the same for all of it: work that is due together shares its reads, and
/// one page has eight pieces. Spread one by one, each piece would cost a read of
/// its own. The factor is 2^32 divided by the golden ratio. It puts numbers that
/// follow each other, or that lie a few apart, evenly over the spread.
fn release_offset(home: ShardId) -> Duration {
    let place = home.0.wrapping_mul(0x9E37_79B9) >> 22;
    RELEASE_SPREAD * place / 1024
}

/// Which shards have moved since the driver last looked.
struct Moves {
    unmoved: Option<watch::Receiver<Option<BTreeSet<ShardId>>>>,
    /// The set at the last look.
    before: Option<BTreeSet<ShardId>>,
    /// The releases of the last [`ATTEMPT_WITHIN`]. No attempt that began before
    /// an older one can still be running.
    released: BTreeMap<ShardId, Instant>,
}

impl Moves {
    fn new(unmoved: Option<&UnmovedShards>) -> Self {
        let mut unmoved = unmoved.map(UnmovedShards::subscribe);
        let before = unmoved
            .as_mut()
            .and_then(|unmoved| unmoved.borrow_and_update().clone());
        Self {
            unmoved,
            before,
            released: BTreeMap::new(),
        }
    }

    /// Wait for another set. Without anybody who gives one this never ends.
    async fn changed(&mut self) {
        if let Some(unmoved) = &mut self.unmoved
            && unmoved.changed().await.is_ok()
        {
            return;
        }
        std::future::pending().await
    }

    /// The shards that have left the set since the last look. The first set
    /// releases nothing, because no shard has left it yet. Its end releases all
    /// that were left: every shard has then moved.
    fn take(&mut self, now: Instant) -> BTreeSet<ShardId> {
        let Some(unmoved) = &mut self.unmoved else {
            return BTreeSet::new();
        };
        let left = unmoved.borrow_and_update().clone();
        let moved = match (&self.before, &left) {
            (Some(before), Some(left)) => before - left,
            (Some(before), None) => before.clone(),
            (None, _) => BTreeSet::new(),
        };
        self.before = left;
        self.released
            .retain(|_, at| now.saturating_duration_since(*at) <= ATTEMPT_WITHIN);
        self.released
            .extend(moved.iter().map(|&shard| (shard, now)));
        moved
    }

    /// Whether `shard` has moved since an attempt that began then. What the
    /// attempt met is over.
    fn released_since(&self, shard: ShardId, began: Instant) -> bool {
        self.released.get(&shard).is_some_and(|at| began <= *at)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum DeadlineSource {
    Row(Stream),
    Retry(Key),
    Conversion(Stream, Key),
}

/// One runtime-owned worker pool; shutdown cancels attempts, never obligations.
pub(crate) async fn run<R: RunRepository + 'static, E: Executor>(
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
    let wakes = repo.wakes();
    let breakers = executor.breakers().cloned();
    let announced = executor.announced().cloned();
    let mut pass = OutboundPass::new(repo, executor, owner, cancel.clone(), clock, None);
    pass.interval = interval;
    // The select below serves the first source that is ready. While commits come one after
    // the other, attempts can end as fast as the loop takes them, and a wake is there again
    // as soon as it was answered. The sources further down, such as the next round and a due
    // retry, would then wait for as long as the load lasts. So the loop goes in cycles: each
    // source has one turn in a cycle, and as many attempts can end in it as there are places.
    let mut completions = 0;
    let mut turn = 0;
    loop {
        pass.refresh_timers();
        let deadline = pass.deadline();
        let next_round = pass.next_round;
        let probe = breakers
            .as_ref()
            .and_then(|pool| pool.probe_delay(pass.clock.now()));
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(result) = pass.tasks.join_next_with_id(),
                if completions < MAX_IN_FLIGHT && !pass.tasks.is_empty() =>
            {
                completions += 1;
                let waits = pass.complete(result);
                // A row without a place has used its slot for a look only. The next committed
                // row gets the slot now, so that thousands of such looks don't hold up the
                // calls to other endpoints.
                if waits {
                    pass.deliver_ready().await;
                }
                // Announced work can wait for the place that is free now.
                pass.deliver_announced().await;
                pass.answer_free_place();
                pass.answer_call_from_rest();
            }
            () = pass.moves.changed(), if turn < 1 => {
                turn = 1;
                pass.release_moved();
            }
            () = async {
                // A timer goes off with the next whole millisecond, and this may be due now.
                if next_round > Instant::now() {
                    tokio::time::sleep_until(next_round).await;
                }
            }, if turn < 2 => {
                turn = 2;
                pass.discover().await;
            }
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
            }, if turn < 3 => {
                turn = 3;
                pass.deliver_ready().await;
            }
            () = async {
                match &announced {
                    Some(announced) => announced.added().await,
                    None => std::future::pending().await,
                }
            }, if turn < 4 => {
                turn = 4;
                pass.deliver_announced().await;
            }
            written = wakes.outgoing(), if turn < 5 => {
                turn = 5;
                pass.written(written);
                pass.answer_call_from_rest();
            }
            // The timer that was set is taken up at the head of the loop.
            _ = async { if let Some(wakeup) = &wakeup { wakeup.notified().await; } else { std::future::pending::<()>().await; } }, if turn < 6 => {
                turn = 6;
            }
            source = async {
                if let Some((due, source)) = deadline {
                    tokio::time::sleep_until(due).await;
                    source
                } else { std::future::pending::<DeadlineSource>().await }
            }, if turn < 7 => {
                turn = 7;
                pass.read_deadline(source).await;
            }
            // Nothing is left that is ready and hasn't had its turn.
            () = std::future::ready(()), if turn > 0 || completions == MAX_IN_FLIGHT => {
                completions = 0;
                turn = 0;
            }
        }
    }
    pass.tasks.abort_all();
    while pass.tasks.join_next().await.is_some() {}
}

/// What its completion needs to know of a running attempt.
struct Admitted {
    key: Key,
    stream: Stream,
    after: PageStart,
    prior_failures: u32,
    /// The shard that the work was waiting for when it was admitted.
    waited_for: Option<ShardId>,
    began: Instant,
    /// Whether it has one of the places for work that comes before its turn.
    early: bool,
}

/// Retains finite discovery cursors, deadlines, retry gates and admitted attempts.
pub(crate) struct OutboundPass<R, E> {
    repo: Arc<R>,
    executor: Arc<E>,
    owner: Arc<RwLock<ShardOwner>>,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
    wakes: Arc<StoreWakes>,
    discovery: Discovery,
    /// When the last round began.
    last_round: Instant,
    /// When the next round is due: `interval` after the last one began, whatever led to that
    /// one and however long it took, unless something brings it forward. There is no second
    /// clock for the ticks, so none of them follows right after a round that came sooner.
    next_round: Instant,
    /// [`TICK`], unless a test wants something else.
    interval: Duration,
    moves: Moves,
    tasks: JoinSet<Result<()>>,
    task_keys: HashMap<Id, Admitted>,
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
        let moves = Moves::new(executor.unmoved_shards());
        let now = Instant::now();
        Self {
            wakes: repo.wakes(),
            repo,
            executor,
            owner,
            cancel,
            clock,
            discovery: Discovery::default(),
            last_round: now,
            next_round: now,
            interval: TICK,
            moves,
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

    /// Make the work due that waited for a shard which has moved since the last
    /// look. A failure from before the move says nothing about the new owner, so
    /// the work starts afresh.
    ///
    /// Only memory changes. The time that the store holds for a next try stays, so
    /// a system Nexus call that an older node has refused can wait longer.
    fn release_moved(&mut self) {
        let now = Instant::now();
        let moved = self.moves.take(now);
        if moved.is_empty() {
            return;
        }
        let nexus = &self.nexus;
        let released = self.retry.release(&moved, now, |stream, key| {
            nexus.get(&stream).is_some_and(|state| state.overrides(key))
        });
        if released > 0 {
            tracing::debug!(
                shards = moved.len(),
                released,
                "work that waited for moved shards is due"
            );
        }
    }

    /// Whether the row had to stay behind for lack of a place at its endpoint.
    fn complete(&mut self, result: Result<(Id, Result<()>), tokio::task::JoinError>) -> bool {
        let Self {
            task_keys,
            home_in_flight,
            busy,
            retry,
            moves,
            ..
        } = self;
        let (id, result) = match result {
            Ok(attempt) => attempt,
            Err(error) => (error.id(), Err(error.into())),
        };
        let no_place = result
            .as_ref()
            .err()
            .and_then(|error| error.downcast_ref::<NoPlace>())
            .cloned();
        let outcome = match &result {
            Ok(()) => "advanced",
            Err(error) if error.is::<crate::circuit_breaker::Blocked>() => "withheld",
            Err(_) if no_place.is_some() => "waiting",
            Err(error) => match error.downcast_ref::<tokeira_storage::RecoveryError>() {
                Some(
                    tokeira_storage::RecoveryError::LegacyState(_)
                    | tokeira_storage::RecoveryError::UnsupportedVersion { .. }
                    | tokeira_storage::RecoveryError::InvalidIdentity { .. }
                    | tokeira_storage::RecoveryError::InvalidPreparation(_),
                ) => "blocked_by_data",
                Some(tokeira_storage::RecoveryError::Obsolete) => "obsolete",
                _ => "retrying",
            },
        };
        if outcome != "withheld" {
            crate::metrics::record_outbound_attempt(outcome);
        }
        let failed = outcome == "retrying" || outcome == "blocked_by_data";
        if let Some(Admitted {
            key,
            stream,
            after,
            prior_failures,
            waited_for,
            began,
            early: _,
        }) = task_keys.remove(&id)
        {
            let home = stream.0;
            let count = home_in_flight
                .get_mut(&home)
                .expect("admitted home count exists");
            *count -= 1;
            if *count == 0 {
                home_in_flight.remove(&home);
            }
            if matches!(outcome, "advanced" | "obsolete") {
                self.discovery.place_freed(home);
            }
            busy.remove(&key);
            if self.nexus.get(&stream).is_some_and(|state| state.deferred) {
                self.changed.mark(stream);
            }
            // A first discovery may learn the destination only after a
            // source read. Its breaker owns the wake, with no retry charge.
            if outcome == "withheld" {
                return false;
            }
            if let Some(no_place) = no_place
                && let Some(state) = self.nexus.get(&stream)
                && let Some(gate) = state.state().gates.get_mut(&key)
            {
                // A free place makes the row eligible at once, so it needs no delay and
                // takes no retry slot from the others.
                gate.no_place = Some(no_place);
                return true;
            }
            // An error of this node, such as of its store, says nothing about the
            // other shard. It can even hide that shard's refusal, if the read fails
            // that follows it. The failures count on, so without the earlier shard
            // the work would sit out its longest wait when that shard has moved.
            let waits_for = result.as_ref().err().filter(|_| failed).and_then(|error| {
                let named = error.downcast_ref::<WaitsForShard>().map(|waits| waits.0);
                named.or(waited_for)
            });
            // The release found no entry of an attempt that was under way. Its
            // failure would count on, and wait for up to 64 seconds more. It has
            // met the owner from before the move, or nobody, so it counts from zero.
            let too_late = waits_for.is_some_and(|shard| moves.released_since(shard, began));
            let failures = if failed && !too_late {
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
                    after: match key {
                        Key::Operation(id, ..) => PageStart::just_before(id),
                        Key::Intent(id) => PageStart::just_before_intent(id),
                        Key::Publication(_) => after,
                    },
                    // Record the ordinary delay even when conversion
                    // owns the wakeup. Eviction never needs a Nexus lock.
                    pending: failed
                        && !self
                            .nexus
                            .get(&stream)
                            .is_some_and(|state| state.overrides(key)),
                    waits_for,
                },
            );
            if failed && let Err(error) = &result {
                // Work can wait for minutes, such as for a shard to move. Only
                // the error says what it waits for.
                tracing::debug!(
                    error = %format_args!("{error:#}"),
                    "outbound attempt did not settle; committed obligation retained"
                );
            }
        }
        false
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
        if let Some((stream, read)) = target
            && let Page::Unread | Page::NoPlace = self.read_page(stream, read).await
        {
            self.read_again(source);
        }
    }

    // A row with a timer of its own can be far from the scan. Its timer has gone off, so
    // without a new one a storage failure would cost it a whole pass.
    fn read_again(&mut self, source: DeadlineSource) {
        let at = Instant::now() + READ_AGAIN;
        match source {
            // The scan finds the stream's next due row by itself.
            DeadlineSource::Row(_) => {}
            DeadlineSource::Conversion(stream, key) => {
                if let Some(state) = self.nexus.get(&stream) {
                    let mut state = state.state();
                    // A lapsed lease leaves the timer alone, and it goes off as soon as
                    // the lease is renewed.
                    if !state.is_armed(key) {
                        state.arm(key, at);
                        self.changed.mark(stream);
                    }
                }
            }
            DeadlineSource::Retry(key) => {
                if let Some(retry) = self.retry.remove(key) {
                    self.retry.insert(
                        key,
                        Retry {
                            due: at,
                            pending: true,
                            ..retry
                        },
                    );
                }
            }
        }
    }

    /// Commits have written into these streams, so they are due.
    fn written(&mut self, streams: BTreeSet<(ShardId, OutgoingStream)>) {
        let now = Instant::now();
        // A test compares this with streams that never rest, which are read in turn only.
        let may_rest = self.wakes.may_rest();
        for (home, stream) in streams {
            // One of a shard that has only just come isn't there yet. It starts out due.
            if let Some(scan) = self.discovery.streams.get_mut(&(home, stream.into())) {
                scan.times.wake(now);
                if may_rest {
                    scan.named.get_or_insert(now);
                }
            }
        }
    }

    /// Take up what commits have written until now, without waiting for one.
    async fn take_written(&mut self) {
        let wakes = self.wakes.clone();
        tokio::select! {
            biased;
            written = wakes.outgoing() => self.written(written),
            () = std::future::ready(()) => {}
        }
    }

    /// Whether a read out of turn may begin. It can take eight places, and early work must keep
    /// to its share even then. That is so as well if every stream rests: a row that only the
    /// order comes to can be there all the same, and it needs one of the other places.
    fn has_early_room(&self) -> bool {
        self.tasks.len() + MAX_PER_HOME <= EARLY_IN_FLIGHT
    }

    /// Have the next round begin at once if a commit has written into a stream, and all rest.
    ///
    /// While a stream has work, the commit waits for the next tick. If commits asked for rounds
    /// then, the order would bring that stream's turn as often as anybody commits. And if the
    /// places don't let the round read the stream, it would only be due again.
    fn answer_call_from_rest(&mut self) {
        let has_place = |home| self.home_in_flight.get(&home).copied().unwrap_or(0) < MAX_PER_HOME;
        if self.has_early_room() && self.discovery.is_called_from_rest(has_place) {
            self.next_round = self.next_round.min(Instant::now());
        }
    }

    /// Have the next round begin as soon as it may if a stream was short of places and can have
    /// one now. Its turn can be some rounds away, and until it comes this holds for each of them.
    ///
    /// The order stays as it is, so no stream comes before another one, and the streams at rest
    /// that it passes over cost nothing. Without this a stream with many rows would get its
    /// eight places once in a circle, and they would stand empty until the ticks have gone
    /// round, which takes 1.6 seconds with 32 homes.
    fn answer_free_place(&mut self) {
        let has_place = |home| self.home_in_flight.get(&home).copied().unwrap_or(0) < MAX_PER_HOME;
        if self.tasks.len() < MAX_IN_FLIGHT && self.discovery.is_called_by_free_place(has_place) {
            self.next_round = self.next_round.min(self.last_round + CLOSEST);
        }
    }

    /// Take note of the homes that came or went, which asks the store nothing, and go one
    /// round over the streams.
    async fn discover(&mut self) {
        self.last_round = Instant::now();
        self.next_round = self.last_round + self.interval;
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
        self.visit_streams().await;
        // A commit may have come after its stream was read.
        self.answer_call_from_rest();
        self.answer_free_place();
    }

    // A live commit has the descriptor in hand. It shares discovery's
    // admission limits but need not wait for a finite scan to wrap around.
    async fn deliver_ready(&mut self) {
        let Some(breakers) = self.executor.breakers().cloned() else {
            return;
        };
        let mut passed_over = true;
        while std::mem::take(&mut passed_over) {
            let budget = ROWS_PER_VISIT.min(MAX_IN_FLIGHT - self.tasks.len());
            let rows = breakers.ready(self.clock.now(), budget, |home| {
                self.home_in_flight.get(&home).copied().unwrap_or(0) < MAX_PER_HOME
            });
            for row in rows {
                let stream = (
                    row.source_home,
                    StreamKind::Operation(row.incarnation.key.kind),
                );
                // Once a shard has left, thousands of its rows can lie ahead of the
                // others. Only one row of a held destination is offered at a time, so
                // each of them would keep the others waiting until the next tick.
                if Attempt::capture(&self.owner, row.source_home).is_none() {
                    breakers.forget(row.incarnation.key.source_run, None);
                    passed_over = true;
                    continue;
                }
                // The scan can meet a row before its commit has announced it. If the row
                // waits for a place since then, the announcement would stay ahead of the
                // later ones for as long as that takes.
                if self.waits_for_place(stream, &row) {
                    breakers.forget_row(row.incarnation);
                    passed_over = true;
                    continue;
                }
                self.read_page(stream, PageRead::Published(Work::Operation(row)))
                    .await;
            }
        }
    }

    /// Try the work that commits have named, as far as its places go. The store isn't
    /// read for it, so this fits between any two reads of the round.
    async fn deliver_announced(&mut self) {
        let Some(announced) = self.executor.announced().cloned() else {
            return;
        };
        while !self.cancel.is_cancelled() && self.tasks.len() < MAX_IN_FLIGHT {
            let mut taken = BTreeMap::<ShardId, usize>::new();
            for attempt in self.task_keys.values().filter(|it| it.early) {
                *taken.entry(attempt.stream.0).or_default() += 1;
            }
            if taken.values().sum::<usize>() >= EARLY_IN_FLIGHT {
                return;
            }
            let count = |places: &BTreeMap<_, _>, home| places.get(&home).copied().unwrap_or(0);
            let work = announced.take(
                |home| {
                    count(&taken, home) < EARLY_PER_HOME
                        && count(&self.home_in_flight, home) < MAX_PER_HOME
                },
                |work| self.busy.contains(&work.key()),
            );
            let Some(work) = work else { return };
            let stream = work.stream();
            // The home's next owner finds its rows in the store.
            if Attempt::capture(&self.owner, stream.0).is_none() {
                announced.forget(stream.0, |_| true);
                continue;
            }
            self.read_page(stream, PageRead::Published(work)).await;
        }
    }

    fn waits_for_place(&self, stream: Stream, row: &OperationRow) -> bool {
        self.nexus.get(&stream).is_some_and(|state| {
            let state = state.state();
            let gate = state.gates.get(&Key::of_operation(row));
            gate.is_some_and(ConversionRetry::waits_for_place)
        })
    }

    /// Go one round over the streams that are due, and read at most [`VISITS_PER_PASS`].
    async fn visit_streams(&mut self) {
        let (round, pace) = (self.last_round, self.interval);
        // The first wake-up of a commit without an answer can come just after a round, and the
        // next round may have no room. So until it is over the rounds count it as a wake-up,
        // also after a read that came too soon and found nothing. But they leave out a stream
        // that had its last visit less than a `pace` ago. A read that finds nothing leaves the
        // stream at rest. If each round named it again, and more of them than it can read, the
        // next one would always begin at once.
        let mut late = self.wakes.late_outgoing();
        late.retain(|&(home, stream)| {
            let scan = self.discovery.streams.get(&(home, stream.into()));
            scan.is_some_and(|scan| scan.visited + pace <= round)
        });
        self.written(late);
        let mut places = self.discovery.visit_budget();
        // A read out of turn may take nothing that a stream with work needs at its turn, which
        // can come soon. One that was short of places needs all that become free in its home.
        // For the others the read leaves the places that announced work leaves too. A home that
        // was at rest when the round began has no such stream.
        let at_work = self.discovery.homes_at_work();
        let mut read = BTreeSet::new();
        let mut follow_ons = Vec::new();
        for _ in 0..VISITS_PER_PASS {
            // A commit may come during the read before this one. There can be sixteen in a
            // row, and as many again for the second pages below.
            self.deliver_announced().await;
            if self.tasks.len() >= MAX_IN_FLIGHT || self.cancel.is_cancelled() {
                break;
            }
            // Before each choice, because the order passes over a stream only if nothing was
            // written into it until now. The first call also begins to listen, before
            // anything is read, so that no read can miss a commit unnoticed.
            self.take_written().await;
            let room = self.has_early_room();
            let short = self.discovery.homes_short_of_places();
            let in_flight = &self.home_in_flight;
            let early = |home| Share::early(at_work.contains(&home));
            // A home without a free place is left out, too. The visit would read nothing, and
            // the stream would then wait for its turn instead of the next round.
            let spare = |home| {
                let taken = in_flight.get(&home).copied().unwrap_or(0);
                room && !short.contains(&home) && taken < early(home).of_home
            };
            let waits = |scan: &StreamScan| scan.waits_out_of_turn(round, pace);
            let now = Instant::now();
            let chosen = self
                .discovery
                .next_due(&mut places, &read, spare, waits, now);
            let Some((stream, out_of_turn)) = chosen else {
                break;
            };
            read.insert(stream);
            let share = if out_of_turn {
                early(stream.0)
            } else {
                Share::IN_TURN
            };
            if let Page::More(rows) = self.visit(stream, share).await {
                follow_ons.push((stream, rows, share));
            }
        }
        // Skipped work must not put an extra storage round trip ahead
        // of another stream's first page or an already due deadline.
        let mut goes_on = true;
        for (stream, rows, share) in follow_ons {
            if goes_on {
                self.deliver_announced().await;
                self.refresh_timers();
                goes_on = self.tasks.len() < MAX_IN_FLIGHT
                    && !self.cancel.is_cancelled()
                    && self.deadline().is_none_or(|(at, _)| at > Instant::now());
            }
            // The first pages of the round have taken places since this one was put off. As
            // with a first page that finds no room, the scan stays where it is, and the next
            // round with room goes on, or the stream's turn.
            if share.early && !(goes_on && self.has_early_room()) {
                continue;
            }
            let page = if goes_on {
                self.read_page(stream, PageRead::FollowOn(rows, share))
                    .await
            } else {
                // The first page was a small one because of the places that were taken.
                Page::Left
            };
            self.note_page(stream, share, &page);
        }
    }

    fn note_page(&mut self, stream: Stream, share: Share, page: &Page) {
        let taken = self.home_in_flight.get(&stream.0).copied().unwrap_or(0);
        let scan = self.discovery.scan(stream);
        scan.note_page(page, taken >= share.of_home);
    }

    /// Read a stream's next page, and decide when the stream is read again.
    ///
    /// The scan goes on where it stopped, whether this is the stream's turn or not. It has no
    /// row from before that place and none from after what was the last one as it began. So
    /// only the next scan is sure to meet what a commit has written meanwhile.
    async fn visit(&mut self, stream: Stream, share: Share) -> Page {
        let scan = self.discovery.scan(stream);
        scan.times.begin(Instant::now());
        scan.visited = self.last_round;
        if scan.named.is_some() && scan.cursor.is_through() {
            // This page would only say that the scan has ended, and what the commit has added
            // would wait for another round.
            scan.cursor = Cursor::new(stream.1);
            if let Some(retries) = self.nexus.get(&stream) {
                retries.state().finish_scan();
                self.changed.mark(stream);
            }
        }
        let new_scan = scan.cursor.begins_scan();
        let page = self.read_page(stream, PageRead::Discovery(share)).await;
        self.note_page(stream, share, &page);
        let may_rest = self.wakes.may_rest();
        let scan = self.discovery.scan(stream);
        if new_scan && !matches!(page, Page::Unread | Page::NoPlace) {
            scan.searches = scan.named.take().is_some();
        }
        match page {
            Page::Empty if may_rest => scan.times.nothing(Instant::now(), None),
            // There are rows, or nobody knows: the read failed or was given up, or the home
            // has no free slot or no lease. The order brings the stream's next turn.
            _ => scan.times.busy(self.last_round),
        }
        scan.part.set_resting(scan.times.rests());
        page
    }

    // Recheck capacity because other streams get their first reads first.
    async fn read_page(&mut self, stream: Stream, read: PageRead) -> Page {
        let Self {
            repo,
            executor,
            owner,
            cancel,
            clock,
            wakes: _,
            discovery,
            last_round: _,
            next_round: _,
            interval: _,
            moves: _,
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
        let share = match read {
            PageRead::Discovery(share) | PageRead::FollowOn(_, share) => share,
            _ => Share::IN_TURN,
        };
        let taken = home_in_flight.get(&stream.0).copied().unwrap_or(0);
        let remaining = share.of_home.saturating_sub(taken);
        if remaining == 0 {
            return Page::NoPlace;
        }
        let Some(attempt) = Attempt::capture(owner, stream.0) else {
            return Page::Unread;
        };
        let mut slots = remaining.min(MAX_IN_FLIGHT - tasks.len());
        let from_storage = !matches!(read, PageRead::Published(_));
        let first_page = matches!(read, PageRead::Discovery(_));
        let follow_on = matches!(read, PageRead::FollowOn(..));
        let scanning = first_page || follow_on;
        let limit = match read {
            PageRead::FollowOn(rows, _) => rows,
            _ => slots,
        };
        let mut targeted;
        let mut published = None;
        // The last is whose look a read of the store is.
        let (cursor, part) = match read {
            PageRead::Published(work) => {
                // If the attempt fails, a targeted retry must resume just
                // before this row, even without a previous descriptor.
                let before = match &work {
                    Work::Operation(row) => PageStart::just_before(row.incarnation.key),
                    Work::Intent(row) => PageStart::just_before_intent(row.key),
                    Work::Publication(_) => PageStart::Publication(None),
                };
                targeted = before.cursor();
                published = Some(work);
                (&mut targeted, None)
            }
            PageRead::Conversion(key) => {
                let Some(state) = nexus
                    .get(&stream)
                    .filter(|state| !state.cancel.is_cancelled())
                else {
                    return Page::Unread;
                };
                changed.mark(stream);
                let Some(after) = state.state().consume_deadline(key) else {
                    return Page::Read;
                };
                targeted = after.cursor();
                (&mut targeted, discovery.part(stream))
            }
            PageRead::Targeted(cursor) => {
                targeted = cursor;
                (&mut targeted, discovery.part(stream))
            }
            PageRead::Discovery(_) | PageRead::FollowOn(..) => {
                let StreamScan { cursor, part, .. } = discovery.scan(stream);
                (cursor, Some(&*part))
            }
        };
        let new_scan = first_page && cursor.begins_scan();
        let nexus_stream = matches!(
            stream.1,
            StreamKind::Operation(OperationKind::NexusStart | OperationKind::NexusCancel)
        );
        let mut preceding = cursor.start();
        let page = if let Some(work) = published {
            Ok(vec![work])
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Page::Read,
                page = async {
                    // Counted as the read is sent, which a cancellation before it prevents.
                    if let Some(part) = part {
                        part.look();
                    }
                    cursor.page(repo.as_ref(), stream, limit).await
                } => page,
            }
        };
        let Ok(page) = page else {
            // The tick retries discovery, and a row with a timer of its own gets a new
            // one, rather than spinning during a storage outage.
            tracing::warn!(
                home = stream.0.0,
                "outbound discovery failed; retrying later"
            );
            return Page::Unread;
        };
        if from_storage && !follow_on {
            // A direct publication has no pending-row observation.
            crate::metrics::record_outbound_pending(page.len());
        }
        let full_page = page.len() == limit;
        let empty = new_scan && page.is_empty();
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
            // A failure's wait holds for a row from its commit too. The delay after a
            // settled attempt doesn't: the row is named because of a later commit.
            let cooldown = retry
                .entries
                .get(&key)
                .filter(|retry| from_storage || nexus_stream || !retry.settled())
                .map(|retry| retry.due);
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
                        return Page::Left;
                    }
                    if let (Some(pool), Work::Operation(row)) = (executor.breakers(), &work) {
                        match pool.before_load(row.incarnation, observed_at) {
                            Err(_) => continue,
                            Ok(permit) => reserved = permit.map(|p| Arc::new(Mutex::new(Some(p)))),
                        }
                    }
                    let Some(place) = state.admit(key, after) else {
                        continue;
                    };
                    attempt.place = place;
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
                return Page::Left;
            }
            // The round came first, and one attempt is enough.
            if from_storage && let Some(announced) = executor.announced() {
                announced.forget(stream.0, |work| work.key() == key);
            }
            // The busy set fences rediscovery. Keep the count and the shard with
            // the attempt so eviction during delivery cannot reset them.
            let (prior_failures, waited_for) = retry
                .remove(key)
                .map_or((0, None), |retry| (retry.failures, retry.waits_for));
            let token = cancel.clone();
            let span = tracing::info_span!("runtime.outbound", tokeira.home = stream.0.0, ?key);
            let future = async move {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => anyhow::bail!("outbound runtime stopped"),
                    _ = attempt.acquisition.cancel.cancelled() => anyhow::bail!("outbound acquisition cancelled"),
                    result = tokio::time::timeout(ATTEMPT_WITHIN, executor.deliver(work, attempt.clone())) => result?,
                }
            }.instrument(span);
            let handle = if let Some(shutdown) = shutdown {
                shutdown.spawn_in(tasks, future)
            } else {
                tasks.spawn(future)
            };
            busy.insert(key);
            task_keys.insert(
                handle.id(),
                Admitted {
                    key,
                    stream,
                    after,
                    prior_failures,
                    waited_for,
                    began: Instant::now(),
                    // Nexus calls come through the breakers, which have no share here.
                    early: share.early || (!from_storage && !nexus_stream),
                },
            );
            *home_in_flight.entry(stream.0).or_default() += 1;
            slots -= 1;
        }
        // If a full page left slots unused it necessarily skipped work,
        // regardless of whether a timer, a busy key or a gate held it back.
        if empty {
            Page::Empty
        } else if first_page && full_page && slots != 0 && limit < ROWS_PER_VISIT {
            Page::More(ROWS_PER_VISIT - limit)
        } else if full_page && slots == 0 && !cursor.is_through() {
            Page::Left
        } else {
            Page::Read
        }
    }

    /// Consume one completed attempt, due gate or fallback discovery iteration.
    #[cfg(feature = "test-support")]
    pub(crate) async fn advance(&mut self) {
        self.release_moved();
        if let Some(result) = self.tasks.try_join_next_with_id() {
            self.complete(result);
        } else {
            self.refresh_timers();
            if let Some((_, source)) = self.deadline().filter(|(at, _)| *at <= Instant::now()) {
                self.read_deadline(source).await;
            } else {
                self.discover().await;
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
