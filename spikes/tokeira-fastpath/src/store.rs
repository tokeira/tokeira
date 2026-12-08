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
//! never twice, so two writes can never wait on each other in a cycle.
//!
//! [`DurableNodeStore::open`] replays the whole log into a fresh memory through
//! the same [`apply`] the writer uses (rule R3), then starts the writer at the
//! next segment number. There are no checkpoints.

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
use tokio::sync::{Mutex, OwnedMutexGuard, mpsc, oneshot};

use crate::{
    fault::FaultPlan,
    log::Log,
    record::{FrameDecoder, Record, RecordWrite, apply, encode_frame},
    stats::{Stats, StatsSnapshot},
    writer::{StopReason, StopState, Submission, Writer, WriterConfig},
};

/// Lock stripes. Enough that unrelated executions rarely share one.
const STRIPES: usize = 4096;

/// Records waiting for the writer before submitters wait for room.
const QUEUE: usize = 65_536;

/// Segments per replay read.
const REPLAY_PAGE: usize = 256;

/// How the store is built.
#[derive(Debug, Clone, Default)]
pub struct StoreConfig {
    /// How the writer batches and retries.
    pub writer: WriterConfig,
}

/// What replay found at start.
#[derive(Debug, Clone, Serialize)]
pub struct ReplayReport {
    /// Segments read.
    pub segments: u64,
    /// Records applied.
    pub records: u64,
    /// Segment bytes read.
    pub bytes: u64,
    /// The number the writer's first segment takes.
    pub next_segment: u64,
    /// Milliseconds replay took.
    pub millis: u64,
}

/// A CHASM node store held in memory and made durable by a log. See the module
/// documentation for the write path and its locking.
pub struct DurableNodeStore {
    memory: Arc<InMemoryChasmNodeStore>,
    tx: mpsc::Sender<Submission>,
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
    /// Replay `log` into a fresh memory and start the writer after its last
    /// segment. Must run inside a Tokio runtime: the writer is a spawned task.
    pub async fn open(
        log: Arc<dyn Log>,
        faults: Arc<FaultPlan>,
        config: StoreConfig,
    ) -> Result<(Self, ReplayReport)> {
        let started = Instant::now();
        let memory = Arc::new(InMemoryChasmNodeStore::new());
        let stats = Arc::new(Stats::default());
        let mut decoder = FrameDecoder::default();
        let (mut segments, mut records, mut bytes) = (0_u64, 0_u64, 0_u64);
        // Segments are numbered densely from 1; a gap is a log this store did not
        // write and cannot trust.
        let mut next = 1_u64;
        loop {
            stats.replay_reads.fetch_add(1, inc());
            let page = log.read(next, REPLAY_PAGE).await.context("replay read")?;
            let done = page.len() < REPLAY_PAGE;
            for (number, segment) in page {
                if number != next {
                    bail!("the log skips from segment {} to {number}", next - 1);
                }
                next += 1;
                segments += 1;
                bytes += segment.len() as u64;
                for record in decoder.push(&segment).context("replay decode")? {
                    match apply(&memory, record).await? {
                        NodePersistOutcome::Applied => records += 1,
                        NodePersistOutcome::Conflict { reason } => {
                            bail!("replay refused record {}: {reason}", records + 1)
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
                "the log ends inside a record ({} bytes of it)",
                decoder.pending()
            );
        }
        let report = ReplayReport {
            segments,
            records,
            bytes,
            next_segment: next,
            millis: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        let stop = Arc::new(StopState::default());
        let (tx, rx) = mpsc::channel(QUEUE);
        let batch_bytes = config.writer.batch_bytes;
        let writer = Writer {
            log,
            memory: memory.clone(),
            faults,
            stats: stats.clone(),
            stop: stop.clone(),
            config: config.writer,
            next,
        };
        tokio::spawn(writer.run(rx));
        let locks: Arc<[Arc<Mutex<()>>]> = (0..STRIPES).map(|_| Arc::new(Mutex::new(()))).collect();
        Ok((
            Self {
                memory,
                tx,
                locks,
                stop,
                stats,
                batch_bytes,
            },
            report,
        ))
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
        self.tx.send(submission).await.map_err(|_| stopped())?;
        done.await.map_err(|_| stopped())
    }

    /// The nodes of `key` in memory, by encoded path.
    async fn stored_nodes(&self, key: &ExecutionKey) -> Result<HashMap<Vec<u8>, ChasmNode>> {
        Ok(self.memory.load_execution(key).await?.into_iter().collect())
    }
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
