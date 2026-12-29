//! Makes the changes of a log durable, brings them into memory, and answers them.
//!
//! Each log has one writer, a task with a queue. It takes everything that waits, up to what
//! DSQL allows in one transaction, and sends it as one append. What comes meanwhile goes with
//! the next one. It never waits for company, so one change alone is as fast as it can be, and
//! the more there are, the more share an append.
//!
//! # What nobody may see
//!
//! A change is applied to memory only once its append is durable, and is answered only once it
//! is applied. The changes are applied in the order in which the log has them. A change of more
//! than [`APPEND_BYTES`] takes several appends with nothing else between them, and counts from
//! the last one on. If that never comes, the log has the beginning of a frame that goes nowhere,
//! and a reader drops it.
//!
//! # When an append doesn't work
//!
//! - **It isn't known whether it did.** The writer reads the log from the append's first number
//!   on. If its own bytes are there, the append is durable. If others are there, another server
//!   has the log. If nothing is, it sends the same append again, after a pause that grows.
//! - **The store refuses the content, or has a row that was taken for new.** The writer sends
//!   the changes again without the copies of runs that were to go with them. If the store still
//!   refuses, it sends them one by one, so that only the one that is to blame gets an error.
//! - **The log belongs to somebody else.** All writers stop.
//!
//! An append that is in doubt stays the same until it is known what became of it. An attempt
//! that nobody waits for any more can still arrive, and if its bytes were others than those of
//! the newest attempt, they would be taken for another server's. A refusal of the content ends
//! the doubt, because it would be the same for each attempt. So does a row that exists.
//!
//! Once an append has been tried for five seconds, everybody who isn't in it is refused at once,
//! until one works. Those who are in it wait, because nobody knows yet what to tell them.

use std::{
    collections::{HashSet, VecDeque},
    mem,
    pin::pin,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use metrics::{counter, gauge, histogram};
use tokeira_storage::fast_path::{
    APPEND_BYTES, APPEND_ROWS, Append, AppendError, DeleteRun, FastPathStore, PartKey, RunPart,
    Segment, StoreRun, VALUE_BYTES,
};
use tokeira_types::RunKey;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, yield_now},
    time::{Instant, sleep, sleep_until, timeout},
};
use uuid::Uuid;

use crate::{
    record::Layout,
    residents::{IdGuard, Residents, Tail},
    serving::{State, StopReason},
};

#[cfg(test)]
mod tests;

/// How long one call of the store may take, how long an append may fail before others are
/// refused, and the longest pause between two attempts.
pub(crate) const PATIENCE: Duration = Duration::from_secs(5);

/// The pause before the second attempt.
pub(crate) const FIRST_PAUSE: Duration = Duration::from_millis(50);

/// The most rows that one append can have beside its segments.
const ROWS: usize = APPEND_ROWS - APPEND_BYTES.div_ceil(VALUE_BYTES);

/// After how many changes that are applied the others get the thread. Thousands can be in an
/// append that an outage has held up.
pub(crate) const AT_ONCE: usize = 64;

const APPEND_SECONDS: &str = "tokeira_fastpath_append_seconds";
const APPEND_CHANGES: &str = "tokeira_fastpath_append_changes";
const APPENDED_BYTES: &str = "tokeira_fastpath_append_bytes";
const APPEND_FAILURES: &str = "tokeira_fastpath_append_failures_total";
const TAIL_BYTES: &str = "tokeira_fastpath_tail_bytes";
const TAIL_SEGMENTS: &str = "tokeira_fastpath_tail_segments";

/// A record on its way into a log.
#[derive(Debug)]
pub struct Entry {
    /// The record's frame.
    pub frame: Bytes,
    /// What becomes durable with it.
    pub rows: Rows,
    /// The workflow IDs that nobody else may have until the record is applied. The writer lets
    /// them go then, whether or not the caller is still there.
    pub guard: Option<IdGuard>,
}

/// The rows that go with a record.
#[derive(Debug, Default)]
pub enum Rows {
    /// None.
    #[default]
    None,
    /// A copy of a run, or parts of one, for a `Stored` or a `StoredPart` record. The change of
    /// the run is in the log already, so if the store won't take the copy, the writer goes on
    /// without.
    Copy {
        /// The run.
        run: RunKey,
        /// The row of the copy, if this makes the copy complete.
        row: Option<StoreRun>,
        /// Parts of the copy.
        parts: Vec<RunPart>,
        /// Parts of the copy before, which this one replaces.
        old_parts: Vec<PartKey>,
    },
    /// What the store has of a run that goes, for a `Deleted` record.
    Deletion(DeleteRun),
}

impl Rows {
    /// How many bytes and how many rows they add to an append.
    fn size(&self) -> (usize, usize) {
        match self {
            Self::None => (0, 0),
            Self::Copy {
                row,
                parts,
                old_parts,
                ..
            } => {
                let last_run = row.as_ref().and_then(|row| row.last_run.as_ref());
                let bytes = row.as_ref().map_or(0, |row| row.body.len())
                    + last_run.map_or(0, |last| last.body.len())
                    + parts.iter().map(|part| part.body.len()).sum::<usize>();
                // The copy's row can move from one table to the other.
                let rows = 2 * usize::from(row.is_some()) + usize::from(last_run.is_some());
                (bytes, rows + parts.len() + old_parts.len())
            }
            Self::Deletion(gone) => (0, 2 + gone.parts.len()),
        }
    }
}

/// Why a record isn't in the log, or why nobody knows whether it is.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WriteError {
    /// The logs aren't open yet, and the caller has waited for long enough.
    #[error(
        "the fast path is still taking over its logs and reading them. Try again in a few seconds"
    )]
    Opening,
    /// The log can't be written at the moment. The change isn't in it.
    #[error(
        "the store has taken no changes for {seconds} seconds, so new ones are refused until it \
         does: {0}",
        seconds = PATIENCE.as_secs()
    )]
    AppendsFailing(Arc<str>),
    /// The store takes other changes, but not this one, whenever it is sent.
    #[error("the store refuses this change: {0}")]
    ChangeRefused(String),
    /// The store has refused an append that had this copy in it. It may have been another one
    /// in the same append.
    #[error("the store refuses a copy: {0}")]
    CopyRefused(String),
    /// A row of a copy was taken for new and exists. It may have been that of another copy in
    /// the same append.
    #[error("a copy was taken for new, and has rows in the store already")]
    CopyExists,
    /// The run was deleted before its copy was on its way.
    #[error("the run of this copy is deleted")]
    RunDeleted,
    /// The fast path has ended in this process. If the append was under way, the change may be
    /// in the log.
    #[error(transparent)]
    Stopped(#[from] StopReason),
}

/// The way into one log.
#[derive(Clone, Debug)]
pub struct Queue {
    log: u8,
    entries: mpsc::UnboundedSender<Waiting>,
    trouble: watch::Receiver<Option<Arc<str>>>,
    state: Arc<State>,
}

impl Queue {
    /// Make `entry` durable and bring it into memory. Dropping this call changes nothing about
    /// what becomes of the entry.
    ///
    /// # Errors
    ///
    /// If it isn't in the log, or if that can't be known. In either case memory doesn't show it.
    pub async fn write(&self, entry: Entry) -> Result<(), WriteError> {
        let (answer, answered) = oneshot::channel();
        // If there is no writer any more, the entry is dropped, and that ends the wait below.
        let _ = self.entries.send(Waiting { entry, answer });
        answered.await.unwrap_or_else(|_| {
            // Usually the fast path has stopped, and that reason counts. A writer that has gone
            // without a word leaves the log and memory in a state that nobody knows.
            let (log, why) = (self.log, "its writer has ended".to_owned());
            Err(self.state.stop(StopReason::Diverged { log, why }).into())
        })
    }

    /// Wait until changes of this log are refused, and say why. Whoever waits for a workflow ID
    /// waits for this as well, because somebody whose change is in doubt can have it.
    pub async fn refusing(&self) -> WriteError {
        let mut trouble = self.trouble.clone();
        tokio::select! {
            reason = self.state.until_stopped() => reason.into(),
            Ok(trouble) = trouble.wait_for(Option::is_some) => {
                WriteError::AppendsFailing(trouble.clone().unwrap_or_default())
            }
        }
    }
}

/// An entry with the one who waits for it.
#[derive(Debug)]
struct Waiting {
    entry: Entry,
    answer: oneshot::Sender<Result<(), WriteError>>,
}

impl Waiting {
    fn answer(self, answer: Result<(), WriteError>) {
        // First of all, so that whoever is answered can have the workflow ID again at once.
        drop(self.entry);
        // The caller may be gone. What it asked for is done all the same.
        let _ = self.answer.send(answer);
    }

    fn is_copy(&self) -> bool {
        matches!(self.entry.rows, Rows::Copy { .. })
    }
}

/// Why an append didn't become durable.
#[derive(Debug)]
enum NotDurable {
    Refused(String),
    RowExists,
    Stopped(StopReason),
}

/// The writer of one log.
#[derive(Debug)]
pub(crate) struct Writer {
    pub(crate) store: Arc<dyn FastPathStore>,
    pub(crate) residents: Arc<Residents>,
    pub(crate) state: Arc<State>,
    pub(crate) log: u8,
    pub(crate) owner: Uuid,
    /// The number that the next segment gets.
    pub(crate) next: u64,
}

impl Writer {
    /// Start writing. The task ends once the fast path has stopped and everybody is answered.
    pub(crate) fn start(self) -> (Queue, JoinHandle<()>) {
        let (queue, task) = self.task();
        (queue, tokio::spawn(task.run()))
    }

    fn task(self) -> (Queue, Task) {
        let (entries, arrivals) = mpsc::unbounded_channel();
        let trouble = watch::Sender::new(None);
        let queue = Queue {
            log: self.log,
            entries,
            trouble: trouble.subscribe(),
            state: self.state.clone(),
        };
        let task = Task {
            label: self.log.to_string(),
            writer: self,
            arrivals,
            waiting: VecDeque::new(),
            one_by_one: 0,
            deadline: Instant::now(),
            trouble,
            newest_error: None,
        };
        (queue, task)
    }
}

/// A writer at work.
struct Task {
    writer: Writer,
    /// The log's number as the metrics have it.
    label: String,
    arrivals: mpsc::UnboundedReceiver<Waiting>,
    /// What is no longer in the queue, and in no append yet.
    waiting: VecDeque<Waiting>,
    /// How many of these go alone, from the first on.
    one_by_one: usize,
    /// When those who aren't in the append under way are refused.
    deadline: Instant,
    /// Says that they are, and why.
    trouble: watch::Sender<Option<Arc<str>>>,
    newest_error: Option<String>,
}

impl Task {
    async fn run(mut self) {
        let state = self.writer.state.clone();
        let reason = loop {
            if let Some(reason) = state.stopped() {
                break reason;
            }
            if self.waiting.is_empty() {
                let arrival = tokio::select! {
                    biased;
                    reason = state.until_stopped() => break reason,
                    arrival = self.arrivals.recv() => arrival,
                };
                let Some(arrival) = arrival else {
                    // Nobody can write any more, and nobody waits.
                    return;
                };
                self.waiting.push_back(arrival);
            }
            self.take_arrivals();
            let batch = self.batch();
            if let Err(reason) = self.write(batch).await {
                break state.stop(reason);
            }
        };
        for waiting in self.waiting.drain(..) {
            waiting.answer(Err(reason.clone().into()));
        }
        // Whoever has got past the check before the queue was closed is still answered.
        self.arrivals.close();
        while let Some(late) = self.arrivals.recv().await {
            late.answer(Err(reason.clone().into()));
        }
    }

    fn take_arrivals(&mut self) {
        while let Ok(arrival) = self.arrivals.try_recv() {
            self.waiting.push_back(arrival);
        }
    }

    /// What goes together, in the order in which it came. One entry that is larger than an
    /// append goes alone.
    fn batch(&mut self) -> Vec<Waiting> {
        let mut most = usize::MAX;
        if self.one_by_one > 0 {
            self.one_by_one -= 1;
            most = 1;
        }
        let mut batch = Vec::new();
        let (mut bytes, mut rows) = (0, 0);
        while let Some(next) = self.waiting.front() {
            let (more_bytes, more_rows) = next.entry.rows.size();
            bytes += more_bytes + next.entry.frame.len();
            rows += more_rows;
            let full = bytes > APPEND_BYTES || rows > ROWS || batch.len() == most;
            if full && !batch.is_empty() {
                break;
            }
            batch.extend(self.waiting.pop_front());
        }
        batch
    }

    /// Bring `batch` into the log and into memory, and answer everybody in it. A change that
    /// the store may refuse for another one's sake goes back to those that wait.
    async fn write(&mut self, batch: Vec<Waiting>) -> Result<(), StopReason> {
        let mut batch = self.without_deleted(batch);
        while !batch.is_empty() {
            let (appends, begins) = lay_out(self.writer.next, &batch);
            let begun = Instant::now();
            let why = match self.append(&appends, &mut batch).await {
                Ok(()) => {
                    self.count(&batch, begun);
                    return self.apply(batch, &begins).await;
                }
                Err(NotDurable::Stopped(reason)) => {
                    for waiting in batch {
                        waiting.answer(Err(reason.clone().into()));
                    }
                    return Err(reason);
                }
                Err(why) => why,
            };
            let (copies, changes): (Vec<_>, Vec<_>) = batch.into_iter().partition(Waiting::is_copy);
            batch = changes;
            match why {
                _ if !copies.is_empty() => {
                    let error = match why {
                        NotDurable::Refused(why) => WriteError::CopyRefused(why),
                        _ => WriteError::CopyExists,
                    };
                    for copy in copies {
                        copy.answer(Err(error.clone()));
                    }
                }
                NotDurable::Refused(why) if batch.len() == 1 => {
                    for change in batch.drain(..) {
                        change.answer(Err(WriteError::ChangeRefused(why.clone())));
                    }
                }
                NotDurable::Refused(_) => {
                    self.one_by_one = batch.len();
                    for change in batch.drain(..).rev() {
                        self.waiting.push_front(change);
                    }
                }
                _ => {
                    let why = "the store has a row for an append that adds none".to_owned();
                    let log = self.writer.log;
                    let reason = StopReason::Diverged { log, why };
                    for change in batch {
                        change.answer(Err(reason.clone().into()));
                    }
                    return Err(reason);
                }
            }
        }
        Ok(())
    }

    /// `batch` without the copies of runs that are deleted by now or go with this very append.
    /// Their rows would stay in the store for ever.
    fn without_deleted(&self, batch: Vec<Waiting>) -> Vec<Waiting> {
        if !batch.iter().any(Waiting::is_copy) {
            return batch;
        }
        let deletions = batch
            .iter()
            .filter_map(|waiting| match &waiting.entry.rows {
                Rows::Deletion(gone) => Some(gone.run),
                _ => None,
            });
        let deleted: HashSet<RunKey> = deletions.collect();
        let mut left = Vec::with_capacity(batch.len());
        for waiting in batch {
            match waiting.entry.rows {
                Rows::Copy { run, .. } if deleted.contains(&run) || !self.knows(run) => {
                    waiting.answer(Err(WriteError::RunDeleted));
                }
                _ => left.push(waiting),
            }
        }
        left
    }

    fn knows(&self, run: RunKey) -> bool {
        let table = self.writer.residents.table(self.writer.log);
        table.get(run).is_some()
    }

    /// Make all `appends` durable, and with the last one the rows of `batch`. The copies are
    /// taken out of it, because they are sent only once.
    async fn append(
        &mut self,
        appends: &[Vec<Segment>],
        batch: &mut [Waiting],
    ) -> Result<(), NotDurable> {
        let (mut stored, mut parts, mut deleted) = (Vec::new(), Vec::new(), Vec::new());
        for waiting in batch {
            match &mut waiting.entry.rows {
                Rows::None => {}
                Rows::Copy {
                    run,
                    row,
                    parts: new_parts,
                    old_parts,
                } => {
                    stored.extend(row.take());
                    parts.append(new_parts);
                    if !old_parts.is_empty() {
                        deleted.push(DeleteRun {
                            run: *run,
                            copy: None,
                            parts: mem::take(old_parts),
                            last_run: None,
                        });
                    }
                }
                Rows::Deletion(gone) => deleted.push(gone.clone()),
            }
        }
        let (log, owner) = (self.writer.log, self.writer.owner);
        let mut left = appends.len();
        for segments in appends {
            left -= 1;
            let mut append = Append {
                log,
                owner,
                first: self.writer.next,
                segments,
                stored: &[],
                parts: &[],
                deleted: &[],
                trim: None,
            };
            if left == 0 {
                append.stored = &stored;
                append.parts = &parts;
                append.deleted = &deleted;
            }
            self.make_durable(append).await?;
            self.writer.next += segments.len() as u64;
            self.count_tail(segments);
        }
        Ok(())
    }

    /// Send `append` until it is durable, or until it is certain that it never will be.
    async fn make_durable(&mut self, append: Append<'_>) -> Result<(), NotDurable> {
        self.deadline = Instant::now() + PATIENCE;
        let (store, state) = (self.writer.store.clone(), self.writer.state.clone());
        let mut pause = FIRST_PAUSE;
        for attempt in 1_u64.. {
            if let Some(reason) = state.stopped() {
                return Err(NotDurable::Stopped(reason));
            }
            let sent = timeout(PATIENCE, store.append(append));
            let error = match self.meanwhile(sent).await {
                Ok(Ok(())) => break,
                Ok(Err(error)) => error,
                Err(_) => AppendError::Unknown(no_answer()),
            };
            let (kind, why) = describe(&error);
            self.failed(kind, attempt, &why);
            match error {
                AppendError::Refused(why) => {
                    self.works();
                    return Err(NotDurable::Refused(why));
                }
                AppendError::RowExists => {
                    self.works();
                    return Err(NotDurable::RowExists);
                }
                AppendError::NotOwner => {
                    let why = "the store took this server for another one";
                    return Err(NotDurable::Stopped(self.replaced(why).await));
                }
                AppendError::Taken | AppendError::Unknown(_) => {}
            }
            match self.read_back(append.segments, attempt).await {
                Some(true) => break,
                Some(false) => {
                    let why = "the log has other bytes where this server writes";
                    return Err(NotDurable::Stopped(self.replaced(why).await));
                }
                None => {}
            }
            let rest = async {
                tokio::select! {
                    () = sleep(pause) => {}
                    _ = state.until_stopped() => {}
                }
            };
            self.meanwhile(rest).await;
            pause = (2 * pause).min(PATIENCE);
        }
        self.works();
        Ok(())
    }

    /// Wait for `work`. If the append has been tried for too long by then, refuse everybody who
    /// isn't in it, and from then on whoever comes.
    async fn meanwhile<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        loop {
            let trouble = self.trouble.borrow().clone();
            tokio::select! {
                biased;
                done = &mut work => return done,
                () = sleep_until(self.deadline), if trouble.is_none() => self.refuse_others(),
                Some(arrival) = self.arrivals.recv(), if trouble.is_some() => {
                    let why = trouble.unwrap_or_default();
                    arrival.answer(Err(WriteError::AppendsFailing(why)));
                }
            }
        }
    }

    fn refuse_others(&mut self) {
        let error = self.newest_error.clone().unwrap_or_else(no_answer);
        tracing::warn!(
            log = self.writer.log,
            %error,
            "an append of the fast path has failed for {PATIENCE:?}, so further changes of this \
             log are refused until it works"
        );
        let why: Arc<str> = error.into();
        self.trouble.send_replace(Some(why.clone()));
        self.take_arrivals();
        self.one_by_one = 0;
        for waiting in self.waiting.drain(..) {
            waiting.answer(Err(WriteError::AppendsFailing(why.clone())));
        }
    }

    /// The store has answered, so there is no reason any more to refuse anybody.
    fn works(&mut self) {
        self.newest_error = None;
        if self.trouble.send_replace(None).is_some() {
            tracing::info!(
                log = self.writer.log,
                "the log of the fast path takes changes again"
            );
        }
    }

    /// Whether the log has `segments` where they were to go. `None` if nothing is there, or if
    /// the store doesn't say.
    async fn read_back(&mut self, segments: &[Segment], attempt: u64) -> Option<bool> {
        let store = self.writer.store.clone();
        let mut left = segments;
        while let Some(next) = left.first() {
            let bytes = left.iter().map(|segment| segment.body.len()).sum();
            let read = store.segments(self.writer.log, next.number, bytes);
            let page = match self.meanwhile(timeout(PATIENCE, read)).await {
                Ok(Ok(page)) => page,
                Ok(Err(error)) => {
                    self.failed("read", attempt, &format!("{error:#}"));
                    return None;
                }
                Err(_) => {
                    self.failed("read", attempt, &no_answer());
                    return None;
                }
            };
            if page.is_empty() {
                // An append is there as a whole or not at all. So a part of it is no part of it.
                return (left.len() < segments.len()).then_some(false);
            }
            for found in page {
                match left.split_first() {
                    Some((ours, rest)) if found == *ours => left = rest,
                    Some(_) => return Some(false),
                    None => break,
                }
            }
        }
        Some(true)
    }

    /// Why this server has to stop, after a sign that another one has the log. `why` is that
    /// sign, in case that nobody else has it.
    async fn replaced(&mut self, why: &str) -> StopReason {
        let (log, store) = (self.writer.log, self.writer.store.clone());
        let rows = self.meanwhile(timeout(PATIENCE, store.logs())).await;
        let rows = rows.ok().and_then(Result::ok).unwrap_or_default();
        let by = rows.iter().find(|row| row.log == log).map(|row| row.owner);
        if by == Some(self.writer.owner) {
            let why = why.to_owned();
            return StopReason::Diverged { log, why };
        }
        StopReason::Replaced { log, by }
    }

    /// Bring a durable batch into memory in the order of the log, and answer each entry once it
    /// is there.
    async fn apply(&mut self, batch: Vec<Waiting>, begins: &[u64]) -> Result<(), StopReason> {
        let log = self.writer.log;
        let mut stopped = None;
        for (index, (waiting, from)) in batch.into_iter().zip(begins).enumerate() {
            if stopped.is_none() {
                let mut table = self.writer.residents.table(log);
                if let Err(mismatch) = table.apply(*from, &waiting.entry.frame) {
                    let why = mismatch.to_string();
                    stopped = Some(StopReason::Diverged { log, why });
                }
            }
            waiting.answer(stopped.clone().map_or(Ok(()), |reason| Err(reason.into())));
            if index % AT_ONCE == AT_ONCE - 1 {
                yield_now().await;
            }
        }
        stopped.map_or(Ok(()), Err)
    }

    fn failed(&mut self, kind: &'static str, attempt: u64, error: &str) {
        let label = self.label.clone();
        counter!(APPEND_FAILURES, "log" => label, "kind" => kind).increment(1);
        tracing::warn!(
            log = self.writer.log,
            first = self.writer.next,
            attempt,
            kind,
            error,
            "an append of the fast path has failed"
        );
        self.newest_error = Some(error.to_owned());
    }

    fn count(&self, batch: &[Waiting], begun: Instant) {
        let label = || self.label.clone();
        let bytes: usize = batch.iter().map(|waiting| waiting.entry.frame.len()).sum();
        histogram!(APPEND_SECONDS, "log" => label()).record(begun.elapsed().as_secs_f64());
        histogram!(APPEND_CHANGES, "log" => label()).record(batch.len() as f64);
        histogram!(APPENDED_BYTES, "log" => label()).record(bytes as f64);
    }

    fn count_tail(&self, segments: &[Segment]) {
        let bytes: usize = segments.iter().map(|segment| segment.body.len()).sum();
        let mut table = self.writer.residents.table(self.writer.log);
        table.tail.segments += segments.len() as u64;
        table.tail.bytes += bytes as u64;
        report_tail(&self.label, table.tail);
    }
}

/// Say how much a log holds.
pub(crate) fn report_tail(log: &str, tail: Tail) {
    gauge!(TAIL_BYTES, "log" => log.to_owned()).set(tail.bytes as f64);
    gauge!(TAIL_SEGMENTS, "log" => log.to_owned()).set(tail.segments as f64);
}

/// The segments of the appends that `batch` takes, from number `first` on, and for each entry
/// from which number on the log has to be kept for it.
fn lay_out(first: u64, batch: &[Waiting]) -> (Vec<Vec<Segment>>, Vec<u64>) {
    let frames = || batch.iter().map(|waiting| &waiting.entry.frame);
    let bytes: usize = frames().map(Bytes::len).sum();
    if bytes <= APPEND_BYTES {
        let mut layout = Layout::new(first, bytes);
        let begins = frames().map(|frame| layout.frame(frame)).collect();
        return (vec![layout.segments()], begins);
    }
    // One change that is larger than an append. It is alone.
    let mut appends = Vec::new();
    let mut next = first;
    for piece in frames().flat_map(|frame| frame.chunks(APPEND_BYTES)) {
        let mut layout = Layout::new(next, piece.len());
        if appends.is_empty() {
            layout.frame(piece);
        } else {
            layout.rest(piece);
        }
        let segments = layout.segments();
        next += segments.len() as u64;
        appends.push(segments);
    }
    (appends, vec![first])
}

/// What there is to say of a call of the store that took too long.
pub(crate) fn no_answer() -> String {
    format!("no answer after {PATIENCE:?}")
}

/// An error as the metrics name it, and what the store said.
fn describe(error: &AppendError) -> (&'static str, String) {
    let kind = match error {
        AppendError::NotOwner => "not_owner",
        AppendError::Taken => "taken",
        AppendError::RowExists => "row_exists",
        // That others are refused for this has nothing to do with whether this one is durable.
        AppendError::Refused(why) => return ("refused", why.clone()),
        AppendError::Unknown(why) => return ("unknown", why.clone()),
    };
    (kind, error.to_string())
}
