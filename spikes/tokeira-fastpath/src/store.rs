//! The durable node store: a [`ChasmNodeRepository`] whose state is memory and
//! whose writes are made durable by the log before memory sees them.
//!
//! Reads go straight to the in-memory store, never to the log (rule R6). Each
//! mutating call:
//!
//! 1. takes the locks of everything it may change — its execution, and for a
//!    start or a delete the business id's current-run pointer;
//! 2. checks its fences against memory and, if one fails, returns
//!    [`NodePersistOutcome::Conflict`] without logging anything;
//! 3. submits its [`Record`] to the writer and waits until the record is durable
//!    and applied;
//! 4. returns.
//!
//! **Why the locks are held across the wait.** A fence checked against memory is
//! only as good as memory's freshness for that execution. Holding the
//! execution's lock from the check until the record is applied means no other
//! write to it can be checked against the state before this one, so every record
//! that reaches the log applies cleanly, in order, here and on replay. Different
//! executions take different locks, so their records share batches; a second
//! write to the same execution waits one batch, which the CHASM engine would
//! otherwise spend reloading after a conflict.
//!
//! The guards travel inside the submission, and the writer drops them only once
//! the record is applied (or the store stops). A caller dropped mid-wait, such as
//! a request whose client cancelled the RPC, therefore cannot release the lock
//! early: its record may still become durable and apply after it is gone, and a
//! write checked against memory in that gap would reach the log behind a record
//! it never saw.
//!
//! The locks are a fixed array of stripes, taken in ascending index order and
//! never twice, so two writes can never wait on each other in a cycle. The
//! stripes are shared by all of the store's logs; two executions on different
//! logs that share a stripe only wait for each other.
//!
//! A store holds one log or several, and each record goes to the log its
//! workflow id picks ([`crate::layout`]). [`DurableNodeStore::open`] replays
//! every log into one fresh memory through the same [`apply`] the writers use
//! (rule R3), the logs side by side, since they touch disjoint executions. For a
//! store of several logs it then claims each log, and only then starts one
//! writer per log at that log's next segment number. Nothing reads memory before
//! `open` returns, so no read, the backfill marker's included, sees a store
//! that some log has not replayed into yet. There are no checkpoints.

use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    fmt,
    hash::{Hash, Hasher},
    sync::Arc,
    time::Instant,
};

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use serde::Serialize;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState};
use tokeira_storage::{
    ChasmNodeRepository, CurrentExecution, CurrentExecutionCursor, CurrentRun, ExpectedVersion,
    InMemoryChasmNodeStore, NodePersistOutcome, NodeWrite,
};
use tokio::{
    sync::{Mutex, OwnedMutexGuard, mpsc, oneshot},
    task::JoinSet,
};

use crate::{
    fault::FaultPlan,
    layout::{Claim, MAX_BATCH_BYTES, claim_owner, log_of},
    log::Log,
    record::{FrameDecoder, Record, RecordWrite, apply, encode_frame},
    stats::{Stats, StatsSnapshot},
    writer::{StopReason, StopState, Submission, Writer, WriterConfig, append_resolved},
};

/// Lock stripes. Enough that unrelated executions rarely share one.
const STRIPES: usize = 4096;

/// Records waiting for the writer before submitters wait for room.
const QUEUE: usize = 65_536;

/// Segments per replay read.
const REPLAY_PAGE: usize = 256;

/// Tries at claiming one log before `open` gives up. Each refused try means
/// another process appended to the log since this one read it; this one reads
/// on and tries again after it (see [`claim`]).
const CLAIM_ATTEMPTS: usize = 16;

/// How the store is built.
#[derive(Debug, Clone, Default)]
pub struct StoreConfig {
    /// How the writer batches and retries.
    pub writer: WriterConfig,
}

/// What replay found at start, over all of the store's logs.
#[derive(Debug, Clone, Serialize)]
pub struct ReplayReport {
    /// The store's logs.
    pub logs: usize,
    /// Segments read, claims included.
    pub segments: u64,
    /// Records applied.
    pub records: u64,
    /// Claim segments read: earlier opens' claims, and any that another process
    /// appended while this one claimed.
    pub claims: u64,
    /// Segment bytes read.
    pub bytes: u64,
    /// For each log, the number its writer's first segment takes, after this
    /// open's claim.
    pub next_segments: Vec<u64>,
    /// Milliseconds replay and the claims took.
    pub millis: u64,
}

/// One log's replay, as far as it has read.
#[derive(Debug, Clone, Copy)]
struct LogReplay {
    /// The next segment number to read, or to write once the end is reached.
    next: u64,
    segments: u64,
    records: u64,
    claims: u64,
    bytes: u64,
}

impl Default for LogReplay {
    fn default() -> Self {
        // Segments are numbered densely from 1.
        Self {
            next: 1,
            segments: 0,
            records: 0,
            claims: 0,
            bytes: 0,
        }
    }
}

/// A CHASM node store held in memory and made durable by a log. See the module
/// documentation for the write path and its locking.
pub struct DurableNodeStore {
    memory: Arc<InMemoryChasmNodeStore>,
    /// One writer's queue per log, indexed as the logs were passed to `open`.
    txs: Vec<mpsc::Sender<Submission>>,
    locks: Arc<[Arc<Mutex<()>>]>,
    stop: Arc<StopState>,
    stats: Arc<Stats>,
    batch_bytes: usize,
}

impl fmt::Debug for DurableNodeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableNodeStore")
            .field("stopped", &self.stop.reason())
            .finish_non_exhaustive()
    }
}

impl DurableNodeStore {
    /// Replay `logs` into a fresh memory, claim them if there are several, and
    /// start one writer per log after its last segment. Must run inside a Tokio
    /// runtime: the writers are spawned tasks.
    ///
    /// `logs` are the store's logs in their fixed order. A store keeps the
    /// number of logs it was created with: a log whose claim names another
    /// place or count, or that a one-log store wrote, is refused, since opening
    /// it would misroute its workflows (see [`crate::layout`]).
    pub async fn open(
        logs: Vec<Arc<dyn Log>>,
        faults: Arc<FaultPlan>,
        config: StoreConfig,
    ) -> Result<(Self, ReplayReport)> {
        let started = Instant::now();
        let count = logs.len();
        if count == 0 {
            bail!("a fast-path store needs at least one log");
        }
        let count32 =
            u32::try_from(count).context("a fast-path store holds at most u32::MAX logs")?;
        if config.writer.batch_bytes > MAX_BATCH_BYTES {
            bail!(
                "a batch of {} bytes exceeds the fast-path store's limit of {MAX_BATCH_BYTES}",
                config.writer.batch_bytes
            );
        }
        let memory = Arc::new(InMemoryChasmNodeStore::new());
        let stats = Arc::new(Stats::default());

        // The logs touch disjoint executions, so they replay side by side into
        // one memory, in whatever interleaving the tasks run.
        let mut replays = JoinSet::new();
        for (index, log) in logs.iter().enumerate() {
            let (log, memory, stats) = (log.clone(), memory.clone(), stats.clone());
            replays.spawn(async move {
                let mut replay = LogReplay::default();
                read_on(index, count, log.as_ref(), &memory, &stats, &mut replay)
                    .await
                    .map(|()| (index, replay))
            });
        }
        let mut replayed = vec![LogReplay::default(); count];
        while let Some(joined) = replays.join_next().await {
            let (index, replay) = joined.context("a replay task failed")??;
            replayed[index] = replay;
        }

        if count > 1 {
            let owner = claim_owner();
            let mut claims = JoinSet::new();
            for (index, (log, mut replay)) in logs.iter().zip(replayed).enumerate() {
                let (log, memory, stats) = (log.clone(), memory.clone(), stats.clone());
                let backoff = config.writer.retry_backoff;
                let ours = Claim {
                    log: u32::try_from(index).expect("a log's place fits u32: the count does"),
                    logs: count32,
                    owner,
                };
                claims.spawn(async move {
                    claim(
                        index,
                        count,
                        ours,
                        log.as_ref(),
                        &memory,
                        &stats,
                        backoff,
                        &mut replay,
                    )
                    .await
                    .map(|()| (index, replay))
                });
            }
            replayed = vec![LogReplay::default(); count];
            while let Some(joined) = claims.join_next().await {
                let (index, replay) = joined.context("a claim task failed")??;
                replayed[index] = replay;
            }
        }

        let report = ReplayReport {
            logs: count,
            segments: replayed.iter().map(|r| r.segments).sum(),
            records: replayed.iter().map(|r| r.records).sum(),
            claims: replayed.iter().map(|r| r.claims).sum(),
            bytes: replayed.iter().map(|r| r.bytes).sum(),
            next_segments: replayed.iter().map(|r| r.next).collect(),
            millis: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        let stop = Arc::new(StopState::default());
        let batch_bytes = config.writer.batch_bytes;
        let mut txs = Vec::with_capacity(count);
        for (index, (log, replay)) in logs.into_iter().zip(&replayed).enumerate() {
            let (tx, rx) = mpsc::channel(QUEUE);
            let writer = Writer {
                index,
                log,
                memory: memory.clone(),
                faults: faults.clone(),
                stats: stats.clone(),
                stop: stop.clone(),
                config: config.writer.clone(),
                next: replay.next,
            };
            tokio::spawn(writer.run(rx));
            txs.push(tx);
        }
        let locks: Arc<[Arc<Mutex<()>>]> = (0..STRIPES).map(|_| Arc::new(Mutex::new(()))).collect();
        Ok((
            Self {
                memory,
                txs,
                locks,
                stop,
                stats,
                batch_bytes,
            },
            report,
        ))
    }

    /// How many logs the store holds.
    pub fn logs(&self) -> usize {
        self.txs.len()
    }

    /// The store's counters.
    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    /// Why the store stopped, if it has.
    pub fn stopped(&self) -> Option<StopReason> {
        self.stop.reason()
    }

    /// The memory reads are served from; for tests comparing state.
    pub fn memory(&self) -> &InMemoryChasmNodeStore {
        &self.memory
    }

    async fn lock(&self, keys: &[u64]) -> Vec<OwnedMutexGuard<()>> {
        let mut stripes: Vec<usize> = keys.iter().map(|k| (*k as usize) % STRIPES).collect();
        stripes.sort_unstable();
        stripes.dedup();
        let mut guards = Vec::with_capacity(stripes.len());
        for stripe in stripes {
            guards.push(self.locks[stripe].clone().lock_owned().await);
        }
        guards
    }

    /// Log `record` and wait until it is durable and applied. `guards` go with it
    /// and are released by the writer after the apply, not by this call's return.
    async fn submit(&self, record: Record, guards: Vec<OwnedMutexGuard<()>>) -> Result<()> {
        if let Some(reason) = self.stop.reason() {
            bail!("fast-path store stopped: {reason}");
        }
        let frame = encode_frame(&record)?;
        if frame.len() > self.batch_bytes {
            bail!(
                "a transition of {} bytes exceeds the log's batch limit of {} bytes",
                frame.len(),
                self.batch_bytes
            );
        }
        let (reply, done) = oneshot::channel();
        let submission = Submission {
            record,
            frame,
            submitted: Instant::now(),
            reply,
            _guards: guards,
        };
        let stopped = || {
            anyhow::anyhow!(
                "fast-path store stopped: {}",
                self.stop.reason().unwrap_or(StopReason::Dropped)
            )
        };
        // Every record of an execution, and of its business id's pointer, goes to
        // the same log (see `crate::layout`).
        let log = log_of(&submission.record, self.txs.len());
        self.txs[log]
            .send(submission)
            .await
            .map_err(|_| stopped())?;
        done.await.map_err(|_| stopped())
    }

    /// The nodes of `key` in memory, by encoded path.
    async fn stored_nodes(&self, key: &ExecutionKey) -> Result<HashMap<Vec<u8>, ChasmNode>> {
        Ok(self.memory.load_execution(key).await?.into_iter().collect())
    }
}

/// Read `log`, the store's log `index` of `count`, from `replay.next` to its
/// end, applying its records to `memory`. Refuses a gap in the numbering, a
/// claim for another place or count, a log of several that starts with records
/// (a one-log store wrote it), and a record that another log should hold.
async fn read_on(
    index: usize,
    count: usize,
    log: &dyn Log,
    memory: &InMemoryChasmNodeStore,
    stats: &Stats,
    replay: &mut LogReplay,
) -> Result<()> {
    // A log ends on a batch boundary, which is a frame boundary, so reading on
    // from where an earlier read ended starts with a fresh decoder.
    let mut decoder = FrameDecoder::default();
    loop {
        stats.replay_reads.fetch_add(1, inc());
        let page = log
            .read(replay.next, REPLAY_PAGE)
            .await
            .with_context(|| format!("replay read of log {index}"))?;
        let done = page.len() < REPLAY_PAGE;
        for (number, segment) in page {
            // A gap is a log this store did not write and cannot trust.
            if number != replay.next {
                bail!(
                    "log {index} skips from segment {} to {number}",
                    replay.next - 1
                );
            }
            replay.next += 1;
            replay.segments += 1;
            replay.bytes += segment.len() as u64;
            // Only a segment that starts at a frame boundary can be a claim; a
            // later segment of a batch starts inside a record (`crate::layout`).
            if decoder.pending() == 0 {
                if let Some(found) = Claim::parse(&segment) {
                    check_claim(index, count, number, found)?;
                    replay.claims += 1;
                    continue;
                }
                if number == 1 && count > 1 {
                    bail!(
                        "log {index} starts with records, not a claim: a store of one log wrote \
                         it, but this store was opened with {count} logs"
                    );
                }
            }
            let records = decoder
                .push(&segment)
                .with_context(|| format!("replay decode of log {index}"))?;
            for record in records {
                let home = log_of(&record, count);
                if home != index {
                    bail!(
                        "log {index} holds a record, in segment {number}, that log {home} of \
                         {count} should hold"
                    );
                }
                match apply(memory, record).await? {
                    NodePersistOutcome::Applied => replay.records += 1,
                    NodePersistOutcome::Conflict { reason } => {
                        bail!(
                            "replay of log {index} refused record {}: {reason}",
                            replay.records + 1
                        )
                    }
                }
            }
        }
        if done {
            break;
        }
    }
    if decoder.pending() != 0 {
        bail!(
            "log {index} ends inside a record ({} bytes of it)",
            decoder.pending()
        );
    }
    Ok(())
}

/// Refuse a claim that does not name log `index` of `count`.
fn check_claim(index: usize, count: usize, number: u64, found: Claim) -> Result<()> {
    let (place, logs) = (found.log as usize, found.logs as usize);
    if logs != count {
        bail!(
            "log {index} was created as one of {logs} logs (its claim at segment {number}), but \
             this store was opened with {count}: a different count would move workflows between \
             logs"
        );
    }
    if place != index {
        bail!(
            "the store's log {index} holds the claim of log {place} at segment {number}: the \
             logs were passed in a different order than they were created in"
        );
    }
    Ok(())
}

/// Append `claim` to `log`, the store's log `index` of `count`, at
/// `replay.next`.
///
/// A refusal means another process appended first: the process that held the
/// logs, still writing, or another process opening the store. Either way its
/// segments are durable and this process is about to take the log over, so it
/// reads them as replay would and tries again after them. Its claims on the
/// other logs have fenced, or soon fence, the process that held them, so the
/// tries end. Giving up at the first refusal would leave this process's other
/// claims fencing the older process, and stop both.
#[allow(clippy::too_many_arguments)] // one log's whole replay state, passed through
async fn claim(
    index: usize,
    count: usize,
    claim: Claim,
    log: &dyn Log,
    memory: &InMemoryChasmNodeStore,
    stats: &Stats,
    backoff: std::time::Duration,
    replay: &mut LogReplay,
) -> Result<()> {
    let segment = [claim.encode()];
    for _ in 0..CLAIM_ATTEMPTS {
        match append_resolved(log, index, stats, backoff, replay.next, &segment).await {
            Ok(()) => {
                replay.next += 1;
                stats.claims.fetch_add(1, inc());
                return Ok(());
            }
            Err(StopReason::Fenced { .. }) => {
                read_on(index, count, log, memory, stats, replay).await?;
            }
            Err(other) => bail!("claiming log {index}: {other}"),
        }
    }
    bail!(
        "could not claim log {index} in {CLAIM_ATTEMPTS} tries: another process kept appending \
         to it"
    )
}

fn hash_of(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn pointer_lock(namespace_id: &str, archetype_id: u32, business_id: &str) -> u64 {
    hash_of(&("pointer", namespace_id, archetype_id, business_id))
}

fn execution_lock(key: &ExecutionKey) -> u64 {
    hash_of(&("execution", key))
}

/// The first fence in `batch` that the `stored` nodes do not satisfy.
fn failed_fence(stored: &HashMap<Vec<u8>, ChasmNode>, batch: &[NodeWrite]) -> Option<String> {
    batch.iter().find_map(|write| {
        let stored = stored
            .get(&write.encoded_path)
            .map(|node| node.metadata.versioned_transition);
        match (write.expected, stored) {
            (ExpectedVersion::Absent, None) => None,
            (ExpectedVersion::Vt(expected), Some(stored)) if stored == expected => None,
            (expected, stored) => Some(format!(
                "node at {:?} expected {expected:?}, stored {stored:?}",
                write.encoded_path
            )),
        }
    })
}

/// The record writes of a batch whose fences the `stored` nodes satisfy, each
/// carrying only what it adds to its stored node. The caller holds the
/// execution's lock until the record is applied, so `stored` is still memory's
/// state when the record applies.
fn record_writes(stored: &HashMap<Vec<u8>, ChasmNode>, batch: Vec<NodeWrite>) -> Vec<RecordWrite> {
    batch
        .into_iter()
        .map(|write| {
            let node = stored.get(&write.encoded_path);
            RecordWrite::new(write, node)
        })
        .collect()
}

#[async_trait]
impl ChasmNodeRepository for DurableNodeStore {
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome> {
        let guards = self.lock(&[execution_lock(key)]).await;
        let stored = self.stored_nodes(key).await?;
        if let Some(reason) = failed_fence(&stored, &batch) {
            return Ok(NodePersistOutcome::Conflict { reason });
        }
        self.submit(
            Record::PersistDirty {
                key: key.clone(),
                writes: record_writes(&stored, batch),
            },
            guards,
        )
        .await?;
        Ok(NodePersistOutcome::Applied)
    }

    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome> {
        let guards = self
            .lock(&[
                pointer_lock(&key.namespace_id, archetype_id, &key.business_id),
                execution_lock(key),
            ])
            .await;
        let pointer = self
            .memory
            .current_run(&key.namespace_id, archetype_id, &key.business_id)
            .await?;
        if pointer != expected_current {
            return Ok(NodePersistOutcome::Conflict {
                reason: "current-run pointer changed during start admission".into(),
            });
        }
        let stored = self.stored_nodes(key).await?;
        if let Some(reason) = failed_fence(&stored, &batch) {
            return Ok(NodePersistOutcome::Conflict { reason });
        }
        self.submit(
            Record::PersistNewExecution {
                key: key.clone(),
                archetype_id,
                writes: record_writes(&stored, batch),
                current,
                expected_current,
            },
            guards,
        )
        .await?;
        Ok(NodePersistOutcome::Applied)
    }

    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        self.memory
            .current_run(namespace_id, archetype_id, business_id)
            .await
    }

    async fn scan_current_executions(
        &self,
        status: LifecycleState,
        after: Option<CurrentExecutionCursor>,
        limit: usize,
    ) -> Result<Vec<CurrentExecution>> {
        self.memory
            .scan_current_executions(status, after, limit)
            .await
    }

    async fn backfill_current_executions(&self, archetype_id: u32, batch: usize) -> Result<usize> {
        // A durable store never holds legacy pointers (no record creates one), so
        // the in-memory backfill copies nothing and changes nothing: there is
        // nothing to log. Refuse loudly if that ever stops being true.
        let copied = self
            .memory
            .backfill_current_executions(archetype_id, batch)
            .await?;
        if copied != 0 {
            bail!("the fast-path store copied {copied} legacy pointers it cannot log");
        }
        Ok(0)
    }

    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>> {
        self.memory.distinct_archetypes().await
    }

    async fn backfill_marker_set(&self, name: &str) -> Result<bool> {
        self.memory.backfill_marker_set(name).await
    }

    async fn set_backfill_marker(&self, name: &str) -> Result<()> {
        if self.memory.backfill_marker_set(name).await? {
            return Ok(());
        }
        // A marker belongs to no execution, so it takes no lock.
        self.submit(
            Record::SetBackfillMarker {
                name: name.to_owned(),
            },
            Vec::new(),
        )
        .await
    }

    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        self.memory.load_execution(key).await
    }

    async fn load_subtree(
        &self,
        key: &ExecutionKey,
        encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        self.memory.load_subtree(key, encoded_prefix).await
    }

    async fn delete_execution(&self, key: &ExecutionKey) -> Result<()> {
        // The delete may clear the business id's pointer, whose lock is keyed by
        // the root's archetype. Read it before locking, then re-read under the
        // lock: if a racing delete or start changed it, take the new one's locks.
        loop {
            let archetype = root_archetype(&self.memory, key).await?;
            let mut keys = vec![execution_lock(key)];
            if let Some(archetype_id) = archetype {
                keys.push(pointer_lock(
                    &key.namespace_id,
                    archetype_id,
                    &key.business_id,
                ));
            }
            let guards = self.lock(&keys).await;
            if root_archetype(&self.memory, key).await? != archetype {
                continue;
            }
            if archetype.is_none() && self.memory.load_execution(key).await?.is_empty() {
                // Nothing to delete; idempotent, and nothing to log.
                return Ok(());
            }
            return self
                .submit(Record::DeleteExecution { key: key.clone() }, guards)
                .await;
        }
    }

    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>> {
        self.memory.scan_executions().await
    }
}

async fn root_archetype(
    memory: &InMemoryChasmNodeStore,
    key: &ExecutionKey,
) -> Result<Option<u32>> {
    Ok(memory
        .load_subtree(key, b"")
        .await?
        .into_iter()
        .find(|(path, _)| path.is_empty())
        .map(|(_, root)| root.metadata.component_type_id))
}

fn inc() -> std::sync::atomic::Ordering {
    std::sync::atomic::Ordering::Relaxed
}
