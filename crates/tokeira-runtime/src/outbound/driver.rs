//! Finite, fair discovery with admission before payload hydration.
//! Cursors and retry delays are disposable. Each home/kind finishes a captured
//! key range, including past failing records, then starts again at the beginning.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, RwLock},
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
const PAGES_PER_TICK: usize = 16;
const RETRY_SLOTS: usize = 4096;
const TICK: Duration = Duration::from_millis(100);

#[derive(Clone, Debug)]
pub(crate) struct Attempt {
    pub(crate) acquisition: ShardAcquisition,
    pub(crate) fence: WriteFence,
    pub(crate) nexus_retry: Option<NexusRetry>,
}

// A worker can answer after its delivery future has left the pool. Share
// only the disposable retry timer with that reply, scoped to one driver
// key (including request and generation) and one acquisition. The existing
// RETRY_SLOTS bound also limits timers for retired operations.
#[derive(Clone, Debug)]
pub(crate) struct NexusRetry {
    cancel: CancellationToken,
    wake: Option<Arc<tokio::sync::Notify>>,
    state: Arc<std::sync::Mutex<ConversionRetry>>,
}

#[derive(Debug, Default)]
struct ConversionRetry {
    failures: u32,
    due: Option<Instant>,
    pending: bool,
}

// Temporal sends the task to the DLQ instead of invoking the handler
// again. We have no durable task queue. Park this incarnation while the
// retry entry lives, leaving timeouts and callbacks independent
// (service/history/queues/executable.go:367-384,574-581,613-623 and
// common/dynamicconfig/constants.go:2860-2869 @ v1.32.0).
const MAX_CONVERSION_FAILURES: u32 = 70;

impl NexusRetry {
    fn state(&self) -> std::sync::MutexGuard<'_, ConversionRetry> {
        self.state.lock().expect("Nexus retry lock poisoned")
    }
}

impl Attempt {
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

    pub(crate) fn retry_nexus_conversion(&self, identities: &dyn tokeira_types::IdentitySource) {
        if let Some(retry) = &self.nexus_retry
            && self.acquisition.valid()
        {
            let mut state = retry.state();
            state.failures = state.failures.saturating_add(1);
            state.due = Some(
                Instant::now() + crate::nexus::conversion_retry_delay(identities, state.failures),
            );
            state.pending = true;
            drop(state);
            if let Some(wake) = &retry.wake {
                wake.notify_one();
            }
        }
    }

    // Consuming the route and classifying a reply straddle awaits. Hold
    // rediscovery until the original request deadline if that work is
    // interrupted. An explicit retry supersedes the hold.
    pub(crate) fn hold_nexus_reply(&self, until: Instant) {
        if let Some(retry) = &self.nexus_retry {
            retry.state().due = Some(until);
        }
    }

    pub(crate) fn nexus_reply_pending(&self) -> bool {
        self.nexus_retry
            .as_ref()
            .is_some_and(|retry| retry.state().due.is_some())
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
}

impl Discovery {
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

#[derive(Debug)]
struct RowDeadline {
    // Compare authoritative due times across pages, without clock-conversion jitter.
    due_at: OffsetDateTime,
    due: Instant,
    after: PageStart,
}

#[derive(Debug)]
struct Retry {
    nexus: Option<NexusRetry>,
    failures: u32,
    due: Instant,
    after: PageStart,
    stream: Stream,
    // A consumed gate is not retried at storage speed if its page misses the row.
    // The ordinary tick remains the backstop, and retains the failure count.
    pending: bool,
}

impl Retry {
    fn schedule(&self) -> Option<(Instant, bool)> {
        if let Some(retry) = &self.nexus {
            if retry.cancel.is_cancelled() {
                return Some((Instant::now(), false));
            }
            let state = retry.state();
            if state.failures >= MAX_CONVERSION_FAILURES {
                return None;
            }
            if let Some(due) = state.due {
                return Some((due, state.pending));
            }
        }
        Some((self.due, self.pending))
    }
}

#[derive(Clone, Copy)]
enum DeadlineSource {
    Row(Stream),
    Retry(Key),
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
    let mut pass = OutboundPass::new(repo, executor, owner, cancel.clone(), clock, None);
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let deadline = pass.deadline();
        let deadline_read = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(result) = pass.tasks.join_next_with_id(), if !pass.tasks.is_empty() => {
                pass.complete(result);
                continue;
            }
            _ = tick.tick() => None,
            _ = async { if let Some(wakeup) = &wakeup { wakeup.notified().await; } else { std::future::pending::<()>().await; } } => None,
            source = async {
                if let Some((due, source)) = deadline {
                    tokio::time::sleep_until(due).await;
                    source
                } else { std::future::pending::<DeadlineSource>().await }
            } => Some(source),
        };
        pass.run_once(deadline_read).await;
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
    task_keys: HashMap<Id, (Key, Stream, PageStart, Option<NexusRetry>)>,
    home_in_flight: BTreeMap<ShardId, usize>,
    busy: BTreeSet<Key>,
    retry: BTreeMap<Key, Retry>,
    row_deadlines: BTreeMap<Stream, RowDeadline>,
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
            retry: BTreeMap::new(),
            row_deadlines: BTreeMap::new(),
            shutdown,
        }
    }

    fn deadline(&self) -> Option<(Instant, DeadlineSource)> {
        let Self {
            tasks,
            home_in_flight,
            row_deadlines,
            retry,
            ..
        } = self;
        (tasks.len() < MAX_IN_FLIGHT)
            .then(|| {
                let available =
                    |home| home_in_flight.get(&home).copied().unwrap_or(0) < MAX_PER_HOME;
                row_deadlines
                    .iter()
                    .filter(|((home, _), _)| available(*home))
                    .map(|(stream, row)| (row.due, DeadlineSource::Row(*stream)))
                    .chain(
                        retry
                            .iter()
                            .filter(|(key, retry)| {
                                !self.busy.contains(key) && available(retry.stream.0)
                            })
                            .filter_map(|(key, retry)| {
                                let (due, pending) = retry.schedule()?;
                                pending.then_some((due, DeadlineSource::Retry(*key)))
                            }),
                    )
                    .min_by_key(|(due, _)| *due)
            })
            .flatten()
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
        crate::metrics::record_outbound_attempt(outcome);
        let failed = outcome == "retrying" || outcome == "blocked_by_data";
        if let Some((key, stream, after, nexus)) = task_keys.remove(&id) {
            let home = stream.0;
            let count = home_in_flight
                .get_mut(&home)
                .expect("admitted home count exists");
            *count -= 1;
            if *count == 0 {
                home_in_flight.remove(&home);
            }
            busy.remove(&key);
            let failures = if failed {
                retry
                    .get(&key)
                    .map_or(1, |retry| retry.failures.saturating_add(1).min(6))
            } else {
                0
            };
            if retry.len() >= RETRY_SLOTS {
                retry.pop_first();
            }
            let due = Instant::now() + Duration::from_secs(1 << failures);
            // Settled rows are normally gone. Retain their cooldown for
            // stale discovery snapshots, but leave any recheck to the tick.
            retry.insert(
                key,
                Retry {
                    nexus,
                    failures,
                    stream,
                    due,
                    after,
                    pending: failed,
                },
            );
            if failed {
                tracing::debug!("outbound attempt did not settle; committed obligation retained");
            }
        }
    }

    async fn run_once(&mut self, deadline_read: Option<DeadlineSource>) {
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
            row_deadlines,
            shutdown,
        } = self;
        if deadline_read.is_none() {
            discovery.refresh(owner, executor.operation_kinds());
            row_deadlines.retain(|stream, _| discovery.streams.contains_key(stream));
            retry.retain(|_, retry| discovery.streams.contains_key(&retry.stream));
        }
        let mut targeted = match deadline_read {
            Some(DeadlineSource::Row(stream)) => row_deadlines
                .remove(&stream)
                .map(|row| (stream, row.after.cursor())),
            Some(DeadlineSource::Retry(key)) => retry.get_mut(&key).map(|retry| {
                retry.pending = false;
                if let Some(nexus) = &retry.nexus {
                    nexus.state().pending = false;
                }
                (retry.stream, retry.after.cursor())
            }),
            None => None,
        };
        let pages = if deadline_read.is_some() {
            usize::from(targeted.is_some())
        } else {
            PAGES_PER_TICK.min(discovery.streams.len())
        };
        for _ in 0..pages {
            if tasks.len() >= MAX_IN_FLIGHT {
                break;
            }
            let Some(stream) = targeted
                .as_ref()
                .map(|(stream, _)| *stream)
                .or_else(|| discovery.next())
            else {
                break;
            };
            let remaining =
                MAX_PER_HOME.saturating_sub(home_in_flight.get(&stream.0).copied().unwrap_or(0));
            if remaining == 0 {
                continue;
            }
            let Some(attempt) = Attempt::capture(owner, stream.0) else {
                continue;
            };
            let cursor = match targeted.as_mut() {
                Some((_, cursor)) => cursor,
                None => {
                    &mut discovery
                        .streams
                        .get_mut(&stream)
                        .expect("selected stream exists")
                        .1
                }
            };
            let mut preceding = cursor.start();
            let page = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                page = cursor.page(repo.as_ref(), stream, remaining.min(MAX_IN_FLIGHT - tasks.len())) => page,
            };
            let Ok(page) = page else {
                // A failed targeted read consumes its gate. The tick retries
                // discovery, rather than spinning during a storage outage.
                tracing::warn!(
                    home = stream.0.0,
                    "outbound discovery failed; retrying a later scan"
                );
                continue;
            };
            crate::metrics::record_outbound_pending(page.len());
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
                if let Work::Operation(row) = &work {
                    let remaining = row.due_at - observed_at;
                    if remaining.is_positive() {
                        // Discovery stays fair and bounded; remember a skipped
                        // row's timer without holding its payload or reserving admission.
                        // Nexus backoff tasks fire at NextAttemptScheduleTime
                        // (components/nexusoperations/statemachine.go:132,552 @ v1.31.0).
                        if let Ok(delay) = Duration::try_from(remaining)
                            && let Some(due) = observed_instant.checked_add(delay)
                            && row_deadlines
                                .get(&stream)
                                .is_none_or(|old| row.due_at < old.due_at)
                        {
                            row_deadlines.insert(
                                stream,
                                RowDeadline {
                                    due_at: row.due_at,
                                    due,
                                    after,
                                },
                            );
                        }
                        continue;
                    }
                }
                let key = work.key();
                if busy.contains(&key)
                    || retry.get(&key).is_some_and(|retry| {
                        retry.schedule().is_none_or(|(due, _)| due > Instant::now())
                    })
                {
                    continue;
                }
                let executor = executor.clone();
                let mut attempt = attempt.clone();
                if matches!(
                    stream.1,
                    StreamKind::Operation(OperationKind::NexusStart | OperationKind::NexusCancel)
                ) {
                    let nexus = retry
                        .get(&key)
                        .and_then(|gate| gate.nexus.clone())
                        .filter(|nexus| !nexus.cancel.is_cancelled())
                        .unwrap_or_else(|| NexusRetry {
                            cancel: attempt.acquisition.cancel.clone(),
                            wake: executor.wakeup(),
                            state: Default::default(),
                        });
                    {
                        let mut state = nexus.state();
                        if state.due.is_some_and(|due| due > Instant::now())
                            || state.failures >= MAX_CONVERSION_FAILURES
                        {
                            continue;
                        }
                        state.due = None;
                        state.pending = false;
                    }
                    attempt.nexus_retry = Some(nexus);
                }
                let nexus = attempt.nexus_retry.clone();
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
                task_keys.insert(handle.id(), (key, stream, after, nexus));
                *home_in_flight.entry(stream.0).or_default() += 1;
            }
        }
    }

    /// Consume one completed attempt, due gate or fallback discovery iteration.
    #[cfg(feature = "test-support")]
    pub(crate) async fn advance(&mut self) {
        if let Some(result) = self.tasks.try_join_next_with_id() {
            self.complete(result);
        } else {
            let source = self
                .deadline()
                .filter(|(at, _)| *at <= Instant::now())
                .map(|(_, source)| source);
            self.run_once(source).await;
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
