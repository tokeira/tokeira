//! The log: densely numbered segments, each written once.
//!
//! A [`Log`] stores byte segments keyed by a segment number. A batch of segments
//! is appended in one transaction, all or nothing. A segment number that is
//! already written is refused, and that refusal is the fence: two processes
//! appending to one log race for the same next number, and only one wins.
//!
//! An append's outcome can be unknown — a timeout or a lost connection after the
//! statement was sent. The log does not guess. The writer resolves the outcome by
//! [`read`](Log::read)ing the segments back (rule R5); see `writer`.
//!
//! [`MemoryLog`] is the log the crash, determinism and fence tests run over. It
//! can lose an append's response after committing it, or fail an append before
//! committing, to exercise that resolution. The Aurora DSQL log is in `dsql`.

use std::{
    collections::BTreeMap,
    fmt::Debug,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use async_trait::async_trait;

/// An append whose outcome the caller does not know. Every append failure is
/// treated this way, even a refusal: a refusal of a retried append may be the
/// first attempt's own committed rows, so only reading them back says whose
/// segments they are.
#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    /// At least one of the segment numbers was already written.
    #[error("segment {0} is already written")]
    Refused(u64),
    /// The append may or may not have committed.
    #[error("append outcome unknown: {0}")]
    Unknown(String),
}

/// A densely numbered, write-once segment log.
#[async_trait]
pub trait Log: Send + Sync + Debug {
    /// Write `segments` as numbers `first`, `first + 1`, … in one transaction.
    async fn append(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), AppendError>;

    /// Read at most `limit` segments numbered `from` or more, in ascending order.
    async fn read(&self, from: u64, limit: usize) -> anyhow::Result<Vec<(u64, Vec<u8>)>>;
}

/// An in-memory [`Log`], shared by the "processes" a test runs one after another
/// or side by side. Counts its calls so a test can assert there were none.
#[derive(Debug, Default)]
pub struct MemoryLog {
    segments: Mutex<BTreeMap<u64, Vec<u8>>>,
    lose_next_response: AtomicBool,
    fail_next_append: AtomicBool,
    appends: AtomicU64,
    reads: AtomicU64,
}

impl MemoryLog {
    /// An empty log.
    pub fn new() -> Self {
        Self::default()
    }

    /// Commit the next append but report its outcome as unknown.
    pub fn lose_next_response(&self) {
        self.lose_next_response.store(true, Ordering::SeqCst);
    }

    /// Fail the next append without committing it, reporting the outcome as unknown.
    pub fn fail_next_append(&self) {
        self.fail_next_append.store(true, Ordering::SeqCst);
    }

    /// Appends attempted.
    pub fn appends(&self) -> u64 {
        self.appends.load(Ordering::SeqCst)
    }

    /// Reads made.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }

    /// Every segment, in order.
    pub fn snapshot(&self) -> Vec<(u64, Vec<u8>)> {
        self.segments
            .lock()
            .expect("memory log mutex poisoned")
            .iter()
            .map(|(n, s)| (*n, s.clone()))
            .collect()
    }
}

#[async_trait]
impl Log for MemoryLog {
    async fn append(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), AppendError> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_append.swap(false, Ordering::SeqCst) {
            return Err(AppendError::Unknown(
                "injected failure before commit".into(),
            ));
        }
        let mut log = self.segments.lock().expect("memory log mutex poisoned");
        let numbers = (first..).take(segments.len());
        if let Some(taken) = numbers.clone().find(|n| log.contains_key(n)) {
            return Err(AppendError::Refused(taken));
        }
        for (n, segment) in numbers.zip(segments) {
            log.insert(n, segment.clone());
        }
        if self.lose_next_response.swap(false, Ordering::SeqCst) {
            return Err(AppendError::Unknown("injected lost response".into()));
        }
        Ok(())
    }

    async fn read(&self, from: u64, limit: usize) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .segments
            .lock()
            .expect("memory log mutex poisoned")
            .range(from..)
            .take(limit)
            .map(|(n, s)| (*n, s.clone()))
            .collect())
    }
}
