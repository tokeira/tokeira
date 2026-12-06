//! The log writer: one task that turns submitted records into durable batches.
//!
//! The writer owns the log's next segment number and keeps exactly one append in
//! flight. When nothing is in flight it takes every record already waiting, up to
//! the batch bound, and appends them as one batch; it never waits on a timer for
//! company. Records that arrive during an append wait for the next one, so the
//! batch grows with load and shrinks to a single record when idle.
//!
//! For each batch, in this order (each step is a named fault point):
//!
//! 1. **Append** the batch's segments in one transaction.
//! 2. **Resolve** an append error by reading the segments back (rule R5): all
//!    present and byte-equal means it committed; none present means it did not,
//!    and the same segments are appended again; anything else means another
//!    writer holds the log, and this one stops. A failed read is retried; the
//!    writer never assumes either outcome.
//! 3. **Durable.** The durable position advances past the batch.
//! 4. **Apply** each record to memory, in log order, through [`apply`] (rules R2
//!    and R3). Readers see a record only from here on.
//! 5. **Reply** to each waiter, in log order. Nothing reaches a caller before the
//!    batch it depends on is durable (rule R1).
//!
//! The writer stops for good — answering every waiter with an error — when the
//! log refuses its segments, when memory refuses a durable record (memory and the
//! log disagree), or when a fault plan halts it. A stopped writer never applies
//! or acknowledges anything again; the process must restart and replay.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokeira_storage::{InMemoryChasmNodeStore, NodePersistOutcome};
use tokio::sync::{OwnedMutexGuard, mpsc, oneshot};
use tracing::{error, warn};

use crate::{
    fault::{FaultAction, FaultPlan, FaultPoint},
    log::Log,
    record::{Record, apply},
    stats::Stats,
};

/// Tokeira's part size for DSQL values: under DSQL's 1 MiB column limit with
/// room for the row's other columns (`docs/architecture/050-dsql-storage.md`).
pub const SEGMENT_BYTES: usize = 960 * 1024;

/// DSQL refuses a transaction that modifies 10 MiB; Tokeira's live limit suite
/// commits 9 MiB. A batch stays at 8 MiB of segment data, so it stays under both
/// that and the 3,000-row limit (at most nine full segments).
pub const BATCH_BYTES: usize = 8 * 1024 * 1024;

/// How the writer batches and retries.
#[derive(Debug, Clone)]
pub struct WriterConfig {
    /// The most bytes in one segment.
    pub segment_bytes: usize,
    /// The most segment bytes in one batch. A record larger than this is refused.
    pub batch_bytes: usize,
    /// The pause before retrying an append that did not commit, or a failed read.
    pub retry_backoff: Duration,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            segment_bytes: SEGMENT_BYTES,
            batch_bytes: BATCH_BYTES,
            retry_backoff: Duration::from_millis(50),
        }
    }
}

/// Why the store stopped.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StopReason {
    /// Another writer wrote the segment this one tried to write.
    #[error("the log refused segment {0}: another process holds the log")]
    Fenced(u64),
    /// Memory refused a durable record.
    #[error("memory refused a durable record ({0}); memory and the log disagree")]
    Diverged(String),
    /// A fault plan halted the store.
    #[error("halted at fault point {0}")]
    Halted(FaultPoint),
    /// Every handle to the store was dropped.
    #[error("the store was dropped")]
    Dropped,
}

/// Shared stop state: set once, by the writer.
#[derive(Debug, Default)]
pub(crate) struct StopState {
    reason: Mutex<Option<StopReason>>,
}

impl StopState {
    pub(crate) fn reason(&self) -> Option<StopReason> {
        self.reason.lock().expect("stop state poisoned").clone()
    }

    fn stop(&self, reason: StopReason) {
        let mut slot = self.reason.lock().expect("stop state poisoned");
        if slot.is_none() {
            *slot = Some(reason);
        }
    }
}

/// A record on its way to the log.
#[derive(Debug)]
pub(crate) struct Submission {
    pub(crate) record: Record,
    pub(crate) frame: Vec<u8>,
    pub(crate) submitted: Instant,
    pub(crate) reply: oneshot::Sender<()>,
    /// The submitter's execution locks. Dropped with the rest of the submission
    /// once its record is applied, or when the store stops, whether or not the
    /// submitter is still waiting (see the store's module documentation).
    pub(crate) _guards: Vec<OwnedMutexGuard<()>>,
}

pub(crate) struct Writer {
    pub(crate) log: Arc<dyn Log>,
    pub(crate) memory: Arc<InMemoryChasmNodeStore>,
    pub(crate) faults: Arc<FaultPlan>,
    pub(crate) stats: Arc<Stats>,
    pub(crate) stop: Arc<StopState>,
    pub(crate) config: WriterConfig,
    /// The number the next batch's first segment takes.
    pub(crate) next: u64,
}

impl Writer {
    pub(crate) async fn run(mut self, mut rx: mpsc::Receiver<Submission>) {
        let mut carry: Option<Submission> = None;
        loop {
            let first = match carry.take() {
                Some(submission) => submission,
                None => match rx.recv().await {
                    Some(submission) => submission,
                    None => {
                        self.stop.stop(StopReason::Dropped);
                        return;
                    }
                },
            };
            let mut bytes = first.frame.len();
            let mut batch = vec![first];
            while bytes < self.config.batch_bytes {
                match rx.try_recv() {
                    Ok(next) if bytes + next.frame.len() > self.config.batch_bytes => {
                        carry = Some(next);
                        break;
                    }
                    Ok(next) => {
                        bytes += next.frame.len();
                        batch.push(next);
                    }
                    Err(_) => break,
                }
            }
            if let Err(reason) = self.flush(batch).await {
                error!(%reason, "fast-path store stopped");
                self.stop.stop(reason);
                // Closing refuses new submissions; dropping the queued ones and the
                // carried one answers their waiters with an error and releases
                // their execution locks.
                //
                // Returning straight after the close would not reach them all. A
                // submitter whose slot was reserved before the close still lands
                // its submission after it (tokio's send does not check for a
                // close), and a dropped receiver empties its queue only once, so a
                // late submission would sit in the channel until the store's last
                // sender went: its caller waiting forever, its locks blocking every
                // later write to its stripes. Receiving until `None`, which tokio
                // returns only once every reserved slot is used or released, drops
                // each one (`Receiver::close`'s documented shutdown).
                rx.close();
                drop(carry.take());
                while let Some(late) = rx.recv().await {
                    drop(late);
                }
                return;
            }
        }
    }

    async fn flush(&mut self, batch: Vec<Submission>) -> Result<(), StopReason> {
        let stream: Vec<u8> = batch.iter().flat_map(|s| s.frame.iter().copied()).collect();
        let segments: Vec<Vec<u8>> = stream
            .chunks(self.config.segment_bytes)
            .map(<[u8]>::to_vec)
            .collect();
        let first = self.next;
        self.fault(FaultPoint::BeforeAppend)?;
        let started = Instant::now();
        self.append_resolved(first, &segments).await?;
        let took = started.elapsed();
        self.fault(FaultPoint::AfterAppend)?;
        self.next = first + segments.len() as u64;
        self.stats
            .batch(batch.len(), segments.len(), stream.len(), took);
        self.fault(FaultPoint::AfterDurable)?;
        let mut replies = Vec::with_capacity(batch.len());
        for submission in batch {
            match apply(&self.memory, submission.record).await {
                Ok(NodePersistOutcome::Applied) => {
                    replies.push((submission.reply, submission.submitted));
                }
                Ok(NodePersistOutcome::Conflict { reason }) => {
                    return Err(StopReason::Diverged(reason));
                }
                Err(e) => return Err(StopReason::Diverged(e.to_string())),
            }
        }
        self.fault(FaultPoint::AfterApply)?;
        for (reply, submitted) in replies {
            self.stats.step(submitted.elapsed());
            // A waiter that gave up is no reason to stop: the record is durable
            // and applied either way.
            let _ = reply.send(());
        }
        Ok(())
    }

    /// Append until the batch is known to have committed (rule R5).
    async fn append_resolved(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), StopReason> {
        loop {
            self.stats.appends.fetch_add(1, inc());
            let error = match self.log.append(first, segments).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            self.stats.append_errors.fetch_add(1, inc());
            warn!(first, %error, "fast-path append failed; reading the segments back");
            if self.committed(first, segments).await? {
                return Ok(());
            }
            tokio::time::sleep(self.config.retry_backoff).await;
        }
    }

    /// Whether the batch is in the log: `true` if every segment is there and
    /// byte-equal, `false` if none is. Retries a failed read; never guesses.
    async fn committed(&self, first: u64, segments: &[Vec<u8>]) -> Result<bool, StopReason> {
        let end = first + segments.len() as u64;
        loop {
            self.stats.resolution_reads.fetch_add(1, inc());
            match self.log.read(first, segments.len()).await {
                Ok(rows) => {
                    let rows: Vec<_> = rows.into_iter().filter(|(n, _)| *n < end).collect();
                    if rows.is_empty() {
                        return Ok(false);
                    }
                    let ours = rows.len() == segments.len()
                        && rows
                            .iter()
                            .zip((first..).zip(segments))
                            .all(|((n, body), (m, segment))| *n == m && body == segment);
                    return if ours {
                        Ok(true)
                    } else {
                        Err(StopReason::Fenced(rows[0].0))
                    };
                }
                Err(error) => {
                    warn!(first, %error, "reading back an unknown append failed; retrying");
                    tokio::time::sleep(self.config.retry_backoff).await;
                }
            }
        }
    }

    fn fault(&self, point: FaultPoint) -> Result<(), StopReason> {
        match self.faults.arrive(point) {
            None => Ok(()),
            Some(FaultAction::Halt) => Err(StopReason::Halted(point)),
            Some(FaultAction::Abort) => {
                error!(%point, "fault plan reached; aborting the process");
                std::process::abort();
            }
        }
    }
}

fn inc() -> std::sync::atomic::Ordering {
    std::sync::atomic::Ordering::Relaxed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{log::MemoryLog, record::encode_frame};

    fn submission(name: &str) -> (Submission, oneshot::Receiver<()>) {
        let record = Record::SetBackfillMarker {
            name: name.to_owned(),
        };
        let (reply, done) = oneshot::channel();
        let submission = Submission {
            frame: encode_frame(&record).unwrap(),
            record,
            submitted: Instant::now(),
            reply,
            _guards: Vec::new(),
        };
        (submission, done)
    }

    // Every waiter of a stopped writer is answered, including one whose slot was
    // reserved before the stop and whose submission lands after it.
    #[tokio::test]
    async fn a_submission_landing_after_a_stop_is_answered() {
        let stop = Arc::new(StopState::default());
        let writer = Writer {
            log: Arc::new(MemoryLog::new()),
            memory: Arc::new(InMemoryChasmNodeStore::new()),
            faults: Arc::new(FaultPlan::at(
                FaultPoint::BeforeAppend,
                1,
                FaultAction::Halt,
            )),
            stats: Arc::new(Stats::default()),
            stop: stop.clone(),
            config: WriterConfig::default(),
            next: 1,
        };
        let (tx, rx) = mpsc::channel(8);
        let late = tx.reserve().await.unwrap();
        let (first, first_done) = submission("first");
        tx.send(first).await.unwrap();
        let running = tokio::spawn(writer.run(rx));

        assert!(first_done.await.is_err());
        let (second, second_done) = submission("second");
        late.send(second);
        tokio::time::timeout(Duration::from_secs(5), second_done)
            .await
            .expect("a submission landing after the stop was left waiting")
            .unwrap_err();
        running.await.unwrap();
        assert_eq!(
            stop.reason(),
            Some(StopReason::Halted(FaultPoint::BeforeAppend))
        );
        assert!(tx.send(submission("third").0).await.is_err());
    }
}
