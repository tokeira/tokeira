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
//! # One append after the other
//!
//! The writer puts an append together only once the one before is in memory. Memory is then
//! exactly what the log and the other tables have, and by that it decides what the append does
//! to stored rows: which copies of runs go with it, what a deletion takes with it, and which run
//! the row of a workflow ID names (the module `batch`). If it began while the last append is
//! still being applied, it would decide by what was, and nobody would notice before a restart.
//! So nothing is under way while an append is applied and answered. That costs a part of the
//! time that an append takes, and it is the price of the rule.
//!
//! # When an append doesn't work
//!
//! - **It isn't known whether it did.** The writer reads the log at the append's first number
//!   until the log answers. If its own bytes are there, the append is durable. If others are
//!   there, another server has the log. If nothing is, it sends the same append again. Each of
//!   these calls comes after a pause that grows.
//! - **It takes longer than five seconds.** A line can be too slow for 8 MiB in that time, and
//!   the same append would never get through. So the writer sends the first half of its segments
//!   next, and later the others. They stay as they were cut, with the same numbers. If the
//!   append of all of them arrives after all, it has the same bytes. The rows of the other
//!   tables go with the last segment. Therefore an append of more than one segment is one frame,
//!   which counts only once all of it is there ([`Layout::several`]). Once appends are fast
//!   again, they get larger again. A single segment can't be split, and neither can the rows.
//!   So if an attempt had no more than that, or had rows, the next one may take twice as long,
//!   up to a minute. The first that works ends this. Everybody else is refused after five
//!   seconds all the same, and a server that stops waits for no attempt that has taken longer.
//! - **The store refuses the content, or has a row that was taken for new.** The writer sends
//!   the changes again without the copies of runs that were to go with them, and tells the
//!   source of the copies if that works. If the store still refuses, it sends the changes one by
//!   one, so that only the one that is to blame gets an error. A row that was taken for new it
//!   looks up and notes in memory (the module `rows`).
//! - **The log belongs to somebody else.** All writers stop at once. If the store hasn't said by
//!   then who that is, the writer looks it up once everybody is answered, for the log output.
//!
//! An append that is in doubt keeps its bytes until it is known what became of it. An attempt
//! that nobody waits for any more can still arrive, and if its bytes were others than those of
//! the newest attempt, they would be taken for another server's. A refusal of the content ends
//! the doubt, because it would be the same for each attempt. So does a row that exists.
//!
//! Once an append has been tried for five seconds, everybody who isn't in it is refused at once,
//! until one works. Those who are in it wait, because nobody knows yet what to tell them.

use std::{
    mem,
    pin::pin,
    sync::{Arc, Weak},
    time::Duration,
};

use bytes::Bytes;
use metrics::{counter, gauge, histogram};
use tokeira_storage::fast_path::{
    APPEND_BYTES, APPEND_ROWS, Append, AppendError, Begins, DeleteRun, FastPathStore, Segment,
    VALUE_BYTES, is_unreadable,
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    task::yield_now,
    time::{Instant, sleep, sleep_until, timeout},
};
use uuid::Uuid;

use crate::{
    metrics::{
        LOG_APPEND_BYTES, LOG_APPEND_CHANGES, LOG_APPEND_FAILURES_TOTAL, LOG_APPEND_PAUSE_SECONDS,
        LOG_APPEND_SECONDS, LOG_TAIL_BYTES, LOG_TAIL_SEGMENTS,
    },
    record::{Claim, Frame, Layout, Record},
    residents::{IdGuard, Residents, Tail},
    serving::{State, StopReason},
};

mod batch;
mod line;
mod rows;
#[cfg(test)]
mod tests;

use batch::Batch;
pub use batch::{CopySource, Pressure, Room, RunCopy};
use line::Line;
use rows::LeftOut;

/// How long one call of the store may take, how long an append may fail before others are
/// refused, and the longest pause between two attempts.
pub(crate) const PATIENCE: Duration = Duration::from_secs(5);

/// How long a call may take at most that is slow and can't ask for less ([`longer`]). At this
/// a segment gets through at 16 KiB in a second.
const MOST_PATIENCE: Duration = Duration::from_secs(60);

/// The pause before the second attempt.
pub(crate) const FIRST_PAUSE: Duration = Duration::from_millis(50);

/// The most segments that one append can have.
const SEGMENTS: usize = APPEND_BYTES.div_ceil(VALUE_BYTES);

/// The most rows that it can have beside them. A trim changes the log's own row as well.
const ROWS: usize = APPEND_ROWS - SEGMENTS - 1;

/// After how many changes that are applied the others get the thread. Thousands can be in an
/// append that an outage has held up.
pub(crate) const AT_ONCE: usize = 64;

/// A change on its way into a log: a `Change`, a `Create` or a `CloseAndStart` record
/// ([`Self::change`]), or a `Deleted` one ([`Self::workflow_deletion`],
/// [`Self::deliveries_deletion`]). The writer makes the other ones itself, with the rows that
/// they speak of.
///
/// One caller doesn't send a second change for a workflow ID before the first is answered. The
/// ID's lock keeps two callers apart, but it can't stop the one that has it. The writer relies
/// on this rule: it decides for all changes of an append what they do to stored rows by what
/// memory has before any of them is applied. If a deletion of an ID's last run and the start of
/// the next one were in the same append, the start's record would name the row that the deletion
/// takes away.
#[derive(Debug)]
pub struct Entry {
    /// The record's frame.
    frame: Frame,
    /// What a `Deleted` record deletes, as far as the caller knows it. It is of the same run as
    /// the record, because nobody can give the two apart.
    deletes: Option<DeleteRun>,
    /// The workflow IDs that nobody else may have until the record is applied. The writer lets
    /// them go then, whether or not the caller is still there.
    _guard: Option<IdGuard>,
    /// Whoever wants the change, if that isn't the one who waits for the answer
    /// ([`Self::for_caller`]).
    caller: Option<Weak<()>>,
}

impl Entry {
    /// The same for a caller that somebody else sends it for, and waits for the answer as well.
    /// The caller is there as long as anybody has a share of what `caller` points to. Once it has
    /// gone, the change is one that nobody waits for ([`Queue::write`]).
    #[must_use]
    pub(crate) fn for_caller(self, caller: Option<Weak<()>>) -> Self {
        Self { caller, ..self }
    }

    /// A run that changes, begins, or ends and is followed by the next one. `guard` has the
    /// workflow IDs that nobody else may have until that is applied.
    ///
    /// If it is the frame of a `Deleted` record all the same, this is a deletion by the run's key
    /// alone. If it passed for something else, the run's rows would stay for ever.
    #[must_use]
    pub fn change(frame: Frame, guard: Option<IdGuard>) -> Self {
        let by_key = |run| DeleteRun {
            run,
            copy: None,
            parts: Vec::new(),
            last_run: None,
        };
        Self {
            deletes: frame.deletes().map(by_key),
            frame,
            _guard: guard,
            caller: None,
        }
    }

    /// The deletion of a workflow, which has ended by then. `namespace` is the workflow's, and
    /// the visibility writer removes its visibility record there.
    ///
    /// `read` is what the caller has read of the run in the store: the table and the parts of its
    /// copy, and its workflow ID with the run itself. All of it but the run counts only as far as
    /// memory doesn't have the run when the writer puts the append together.
    ///
    /// The run alone is enough only if memory has all of it ([`Resident::key`] is there). Of a
    /// run that is cut, and of one that it doesn't know, memory can't say which rows there are.
    /// They would stay for ever, so such a deletion is refused
    /// ([`WriteError::CopyUnread`]).
    ///
    /// `guard` has the workflow ID of the run, or the caller holds that until this is answered. A
    /// start decides by the ID's last run, and must not do so while that one goes.
    ///
    /// [`Resident::key`]: crate::residents::Resident::key
    #[must_use]
    pub fn workflow_deletion(
        read: DeleteRun,
        namespace: NamespaceId,
        guard: Option<IdGuard>,
    ) -> Self {
        Self::deletion(read, None, Some(namespace), guard)
    }

    /// The deletion of a workflow's callback deliveries. They have no visibility record, but one
    /// of them can still wait. `ran` says so, as in [`Record::Deleted`], and nobody checks it if
    /// memory doesn't have all of the run. `read` and `guard` are as for a workflow
    /// ([`Self::workflow_deletion`]).
    #[must_use]
    pub fn deliveries_deletion(read: DeleteRun, ran: Option<u64>, guard: Option<IdGuard>) -> Self {
        Self::deletion(read, ran, None, guard)
    }

    fn deletion(
        read: DeleteRun,
        ran: Option<u64>,
        visibility_in: Option<NamespaceId>,
        guard: Option<IdGuard>,
    ) -> Self {
        let record = Record::Deleted {
            run: read.run,
            ran,
            visibility_in,
        };
        Self {
            frame: record.frame().expect("the key of a run is small"),
            deletes: Some(read),
            _guard: guard,
            caller: None,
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
    /// The caller has gone before any append had the change. It isn't in the log.
    #[error("the change isn't made, because nobody waits for it any more")]
    Abandoned,
    /// A deletion has only the run's key, and memory doesn't have all of the run. Nothing of it
    /// is deleted. It works with what the store has of the run ([`Entry::workflow_deletion`]).
    #[error(
        "run {} can't be deleted by its key alone, because it isn't loaded. Read its copy in the \
         store first, and name what is there", .0.0
    )]
    CopyUnread(RunKey),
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
    copies_wanted: Arc<Notify>,
    trouble: watch::Receiver<Option<Arc<str>>>,
    state: Arc<State>,
    /// How many entries this has got so far, so that a test can wait for one.
    #[cfg(test)]
    pub(crate) sent: Arc<std::sync::atomic::AtomicUsize>,
    /// Whether the writer waits for work, so that a test can wait for that.
    #[cfg(test)]
    waits: watch::Receiver<bool>,
}

impl Queue {
    /// Have the writer ask its [`CopySource`] now, although no change may come for a long time.
    pub fn wake(&self) {
        self.copies_wanted.notify_one();
    }

    /// Make `entry` durable and bring it into memory.
    ///
    /// Once an append has had the entry, it is carried out or refused, and dropping this call
    /// changes nothing about that. Before that, the writer drops an entry that nobody waits for,
    /// together with its locks. It does so when it next looks at its queue to put an append
    /// together, and not at the moment when the call is dropped. While an append is under way
    /// the locks are therefore still held.
    ///
    /// So what waits is bounded by those who are there to wait. It also means that a change
    /// which somebody in this server sends, and doesn't wait for, may never happen: whoever has
    /// to get it done waits for the answer, or sends it again.
    ///
    /// # Errors
    ///
    /// If it isn't in the log, or if that can't be known. In either case memory doesn't show it.
    pub async fn write(&self, entry: Entry) -> Result<(), WriteError> {
        let (answer, answered) = oneshot::channel();
        // If there is no writer any more, the entry is dropped, and that ends the wait below.
        let _ = self.entries.send(Waiting { entry, answer });
        #[cfg(test)]
        self.sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        answered.await.unwrap_or_else(|_| {
            // Usually the fast path has stopped, and that reason counts. A writer that has gone
            // without a word leaves the log and memory in a state that nobody knows.
            let (log, why) = (self.log, "its writer has ended".to_owned());
            Err(self.state.stop(StopReason::Diverged { log, why }).into())
        })
    }

    /// Wait until the writer has nothing left to do of what it was sent and asked for by now, or
    /// has ended.
    #[cfg(test)]
    pub(crate) async fn rests(&self) {
        crate::testing::turns().await;
        let mut waits = self.waits.clone();
        let rests = timeout(Duration::from_secs(600), waits.wait_for(|waits| *waits)).await;
        assert!(rests.is_ok(), "the writer never comes to an end");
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

    /// Comes to its end once this log takes changes again, if it refuses them now or at any time
    /// after this call. Whoever sends a change calls this first. If the log has recovered between
    /// the refusal and the first look at this, it ends at once.
    pub fn takes_again(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut trouble = self.trouble.clone();
        let refuses = trouble.borrow_and_update().is_some();
        async move {
            // If the writer has ended, the stop says so.
            if !refuses {
                let _ = trouble.changed().await;
            }
            let _ = trouble.wait_for(Option::is_none).await;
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

    fn is_abandoned(&self) -> bool {
        let caller = self.entry.caller.as_ref();
        self.answer.is_closed() || caller.is_some_and(|caller| caller.strong_count() == 0)
    }
}

/// Why an append didn't become durable.
#[derive(Debug)]
enum NotDurable {
    /// It is refused, or has a row that exists, and would be each time.
    Never(AppendError),
    Stopped(StopReason),
}

/// What a log has where an append was to go.
#[derive(Debug)]
enum Found {
    /// This server's bytes, of whichever attempt.
    Ours,
    /// Those of another server, and which one that is if they are its claim.
    Others(Option<Uuid>),
    Nothing,
}

/// The writer of one log.
#[derive(Debug)]
pub(crate) struct Writer {
    pub(crate) store: Arc<dyn FastPathStore>,
    pub(crate) copies: Arc<dyn CopySource>,
    pub(crate) residents: Arc<Residents>,
    pub(crate) state: Arc<State>,
    pub(crate) log: u8,
    pub(crate) owner: Uuid,
    /// The number that the next segment gets.
    pub(crate) next: u64,
}

impl Writer {
    /// The way in, and the work of the writer. That ends once the fast path has stopped and
    /// everybody is answered.
    pub(crate) fn start(self) -> (Queue, impl Future<Output = ()>) {
        let (queue, task) = self.task();
        (queue, task.run())
    }

    fn task(self) -> (Queue, Task) {
        let (entries, arrivals) = mpsc::unbounded_channel();
        let trouble = watch::Sender::new(None);
        #[cfg(test)]
        let waits = watch::Sender::new(false);
        let queue = Queue {
            log: self.log,
            entries,
            copies_wanted: Arc::default(),
            trouble: trouble.subscribe(),
            state: self.state.clone(),
            #[cfg(test)]
            sent: Arc::default(),
            #[cfg(test)]
            waits: waits.subscribe(),
        };
        let task = Task {
            label: self.log.to_string(),
            writer: self,
            arrivals,
            copies_wanted: queue.copies_wanted.clone(),
            waiting: Line::default(),
            one_by_one: 0,
            at_a_time: SEGMENTS,
            ended: None,
            deadline: Instant::now(),
            trouble,
            newest_error: None,
            owner_unknown: None,
            #[cfg(test)]
            waits,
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
    /// Says that the source of the copies is to be asked, although no change waits.
    copies_wanted: Arc<Notify>,
    /// What is no longer in the queue, and in no append at the moment.
    waiting: Line,
    /// How many of these go alone, from the first on. They were in an append that the store has
    /// refused.
    one_by_one: usize,
    /// How many segments the store gets in one transaction. Fewer once that many took too long.
    at_a_time: usize,
    /// When the last append became durable, if the writer hasn't waited for work since.
    ended: Option<Instant>,
    /// When those who aren't in the append under way are refused.
    deadline: Instant,
    /// Says that they are, and why.
    trouble: watch::Sender<Option<Arc<str>>>,
    newest_error: Option<String>,
    /// What showed that another server has the log, if that didn't show which one it is.
    owner_unknown: Option<&'static str>,
    /// Says for [`Queue::rests`] whether this waits for work.
    #[cfg(test)]
    waits: watch::Sender<bool>,
}

impl Task {
    async fn run(mut self) {
        let state = self.writer.state.clone();
        let reason = loop {
            if let Some(reason) = state.stopped() {
                break reason;
            }
            self.take_arrivals();
            let batch = self.batch();
            if !batch.is_empty() {
                if let Err(reason) = self.write(batch).await {
                    break state.stop(reason);
                }
                continue;
            }
            // The source has been told that one of its copies can't be. It may have another one.
            if batch.has_refused {
                yield_now().await;
                continue;
            }
            // From here on it waits for work.
            self.ended = None;
            #[cfg(test)]
            self.waits.send_replace(true);
            tokio::select! {
                biased;
                reason = state.until_stopped() => break reason,
                arrival = self.arrivals.recv() => match arrival {
                    Some(arrival) => self.waiting.push_back(arrival),
                    // Nobody can write any more, and nobody waits.
                    None => return,
                },
                () = self.copies_wanted.notified() => {}
            }
            #[cfg(test)]
            self.waits.send_replace(false);
        };
        for waiting in self.waiting.take_all() {
            waiting.answer(Err(reason.clone().into()));
        }
        // Whoever has got past the check before the queue was closed is still answered.
        self.arrivals.close();
        while let Some(late) = self.arrivals.recv().await {
            late.answer(Err(reason.clone().into()));
        }
        if let Some(sign) = self.owner_unknown {
            self.report_owner(sign).await;
        }
    }

    /// Take what is in the queue now. Others can come as fast as this takes them, and they must
    /// not hold up those who are here.
    fn take_arrivals(&mut self) {
        for _ in 0..self.arrivals.len() {
            if let Ok(arrival) = self.arrivals.try_recv() {
                self.waiting.push_back(arrival);
            }
        }
    }

    /// Drop the changes that nobody waits for any more, and with them the locks that they hold.
    ///
    /// Those that go one by one stay. An append has had them, and from then on the caller counts
    /// on it that the change is made or refused, whether or not it is still there.
    fn drop_abandoned(&mut self) {
        for waiting in self.waiting.take_abandoned(self.one_by_one) {
            // Somebody can still wait for the answer, although not for the change.
            waiting.answer(Err(WriteError::Abandoned));
        }
    }

    /// What goes together: changes that wait, and copies of runs beside them.
    fn batch(&mut self) -> Batch {
        self.drop_abandoned();
        let (log, residents) = (self.writer.log, &self.writer.residents);
        if self.one_by_one > 0 {
            self.one_by_one -= 1;
            return Batch::take(&mut self.waiting, 1, log, residents);
        }
        // The rows of the copies can't be spread over several transactions, so an append that
        // has some is no larger than what got through before. One row beside one segment is the
        // least that a copy needs.
        let most = self.at_a_time.max(2) * VALUE_BYTES;
        let most = most.min(APPEND_BYTES);
        let source = &*self.writer.copies;
        let waiting = &mut self.waiting;
        let next = waiting.front().map_or(0, |next| next.entry.frame.len());
        let have_to_wait = match source.pressure(log, residents) {
            Pressure::None => false,
            Pressure::Large => next > APPEND_BYTES,
            Pressure::All => true,
        };
        if have_to_wait {
            let mut batch = Batch::default();
            // Copies could always fill an append, and then no change would ever go.
            let changes = waiting.bytes().min(most / 2);
            let room = (most - changes, changes);
            batch.add_copies(source, log, residents, room, waiting);
            if batch.makes_room() {
                batch.take_covered(waiting, log, residents);
                return batch;
            }
            if batch.has_copies() {
                batch.take_beside(waiting, most, log, residents);
                // If one has no place there, the copies wait. Otherwise such copies could come
                // again and again, and it would never go.
                if !batch.changes.is_empty() || waiting.is_empty() {
                    return batch;
                }
            } else if batch.has_refused {
                return batch;
            }
        }
        let mut batch = Batch::take(waiting, usize::MAX, log, residents);
        batch.add_copies(source, log, residents, (most, 0), waiting);
        batch
    }

    /// Bring `batch` into the log and into memory, and answer everybody in it. A change that
    /// the store may refuse for another one's sake goes back to those that wait.
    async fn write(&mut self, mut batch: Batch) -> Result<(), StopReason> {
        let (log, residents) = (self.writer.log, self.writer.residents.clone());
        let mut left_out: Option<LeftOut> = None;
        loop {
            batch.decide(log, &residents).await;
            batch.trims(log, &residents, self.writer.next);
            let (appends, begins) = lay_out(self.writer.next, &batch);
            let why = match self.append(&appends, &batch).await {
                Ok(()) => {
                    self.apply(batch, &begins).await?;
                    if let Some(left_out) = left_out {
                        self.without(left_out).await?;
                    }
                    return Ok(());
                }
                Err(NotDurable::Never(why)) => why,
                Err(NotDurable::Stopped(reason)) => {
                    for change in batch.changes {
                        change.answer(Err(reason.clone().into()));
                    }
                    return Err(reason);
                }
            };
            if !batch.has_copies() {
                return self.refused(batch.changes, why);
            }
            // A change can be to blame as well. That shows when it is sent without them.
            let copies = LeftOut {
                runs: mem::take(&mut batch.copied),
                stored: mem::take(&mut batch.stored),
                why,
            };
            if batch.changes.is_empty() {
                return self.without(copies).await;
            }
            left_out = Some(copies);
            batch = batch.without_copies();
        }
    }

    /// Find out which of `changes` it is that the store won't take.
    fn refused(&mut self, mut changes: Vec<Waiting>, why: AppendError) -> Result<(), StopReason> {
        let AppendError::Refused(why) = why else {
            let why = "the store has a row for an append that adds none".to_owned();
            let log = self.writer.log;
            let reason = StopReason::Diverged { log, why };
            for change in changes {
                change.answer(Err(reason.clone().into()));
            }
            return Err(reason);
        };
        if let [_] = changes.as_slice() {
            for change in changes {
                change.answer(Err(WriteError::ChangeRefused(why.clone())));
            }
            return Ok(());
        }
        self.one_by_one = changes.len();
        for change in changes.drain(..).rev() {
            self.waiting.push_front(change);
        }
        Ok(())
    }

    /// Make all `appends` durable, and with the last segment what `batch` does to other rows.
    async fn append(&mut self, appends: &[Vec<Segment>], batch: &Batch) -> Result<(), NotDurable> {
        for (index, segments) in appends.iter().enumerate() {
            let batch = (index + 1 == appends.len()).then_some(batch);
            let mut left = segments.as_slice();
            while !left.is_empty() {
                let durable = self.make_durable(left, batch).await?;
                left = &left[durable..];
            }
        }
        Ok(())
    }

    /// Send `segments` until they are durable, or until it is certain that they never will be.
    /// If the store is too slow for all of them, only the first ones go. Gives how many those
    /// were. What `batch` does to other rows goes with the last segment.
    async fn make_durable(
        &mut self,
        segments: &[Segment],
        batch: Option<&Batch>,
    ) -> Result<usize, NotDurable> {
        let begun = Instant::now();
        if let Some(ended) = self.ended.take() {
            let pause = (begun - ended).as_secs_f64();
            histogram!(LOG_APPEND_PAUSE_SECONDS, "log" => self.label.clone()).record(pause);
        }
        self.deadline = begun + PATIENCE;
        let (store, state) = (self.writer.store.clone(), self.writer.state.clone());
        let (mut pause, mut patience) = (FIRST_PAUSE, PATIENCE);
        let mut attempt = 0;
        let durable = loop {
            if let Some(reason) = state.stopped() {
                return Err(NotDurable::Stopped(reason));
            }
            attempt += 1;
            // Each attempt has the same segments as the one before, or fewer of them. So
            // whichever of them arrives in the end, its bytes are the right ones.
            let piece = &segments[..segments.len().min(self.at_a_time)];
            let batch = batch.filter(|_| piece.len() == segments.len());
            let append = Append {
                log: self.writer.log,
                owner: self.writer.owner,
                first: self.writer.next,
                segments: piece,
                stored: batch.map_or(&[], |batch| &batch.stored),
                parts: batch.map_or(&[], |batch| &batch.parts),
                deleted: batch.map_or(&[], |batch| &batch.deleted),
                trim: batch.and_then(|batch| batch.trim),
            };
            let sent_at = Instant::now();
            let error = match self.answer(patience, store.append(append)).await {
                Ok(Ok(())) => {
                    let bytes = bytes_of(piece) + batch.map_or(0, Batch::row_bytes);
                    self.took(bytes, sent_at.elapsed());
                    break piece;
                }
                Ok(Err(error)) => error,
                Err(why) => {
                    // Otherwise what can't get smaller would be tried for ever.
                    if piece.len() == 1 || batch.is_some_and(Batch::has_rows) {
                        patience = longer(patience);
                    }
                    self.at_a_time = (piece.len() / 2).max(1);
                    AppendError::Unknown(why)
                }
            };
            let (kind, why) = describe(&error);
            self.failed(kind, attempt, &why);
            match error {
                AppendError::Refused(_) | AppendError::RowExists => {
                    self.works();
                    return Err(NotDurable::Never(error));
                }
                AppendError::NotOwner => {
                    let sign = "the store took this server for another one";
                    return Err(NotDurable::Stopped(self.replaced(sign, None)));
                }
                AppendError::Taken | AppendError::Unknown(_) => {}
            }
            match self.read_back(&piece[0], attempt, &mut pause).await? {
                Found::Ours => break piece,
                Found::Others(by) => {
                    let sign = "the log has other bytes where this server writes";
                    return Err(NotDurable::Stopped(self.replaced(sign, by)));
                }
                Found::Nothing => self.rest(&mut pause).await,
            }
        };
        self.works();
        self.writer.next += durable.len() as u64;
        let batch = batch.filter(|_| durable.len() == segments.len());
        self.count(durable, batch.map_or(0, |batch| batch.changes.len()), begun);
        Ok(durable.len())
    }

    /// Learn from an append of so many bytes how much gets through in time. An append that took
    /// a quarter of the time says that twice as much does, if it was at least half as large as
    /// it could be.
    fn took(&mut self, bytes: usize, time: Duration) {
        if time < PATIENCE / 4 && 2 * bytes >= self.at_a_time * VALUE_BYTES {
            self.at_a_time = (2 * self.at_a_time).min(SEGMENTS);
        }
    }

    /// Wait before the next attempt. The pauses grow. A server that stops doesn't wait.
    async fn rest(&mut self, pause: &mut Duration) {
        let state = self.writer.state.clone();
        let over = sleep(*pause);
        let rest = async {
            tokio::select! {
                () = over => {}
                _ = state.until_stopped() => {}
            }
        };
        self.meanwhile(rest).await;
        *pause = (2 * *pause).min(PATIENCE);
    }

    /// What the store answers to `call`, or that it hasn't answered for as long as `patience`
    /// says. Once the server stops, it waits for [`PATIENCE`] and no longer.
    async fn answer<T>(
        &mut self,
        patience: Duration,
        call: impl Future<Output = T>,
    ) -> Result<T, String> {
        let (state, begun) = (self.writer.state.clone(), Instant::now());
        let stops = async {
            sleep(PATIENCE).await;
            state.until_stopped().await
        };
        let answer = async {
            tokio::select! {
                biased;
                answer = call => Some(answer),
                () = sleep(patience) => None,
                _ = stops => None,
            }
        };
        let answer = self.meanwhile(answer).await;
        answer.ok_or_else(|| no_answer(begun.elapsed()))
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
        let error = self.newest_error.clone();
        let error = error.unwrap_or_else(|| no_answer(PATIENCE));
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
        for waiting in self.waiting.take_all() {
            waiting.answer(Err(WriteError::AppendsFailing(why.clone())));
        }
    }

    /// The store has answered, so there is no reason any more to refuse anybody.
    fn works(&mut self) {
        self.newest_error = None;
        // Only what changes counts as news ([`Queue::takes_again`]).
        let was_refusing = |trouble: &mut Option<_>| trouble.take().is_some();
        if self.trouble.send_if_modified(was_refusing) {
            tracing::info!(
                log = self.writer.log,
                "the log of the fast path takes changes again"
            );
        }
    }

    /// What the log has where an append was to go whose first segment is `first`. The store is
    /// asked until it says so, and nothing is sent before that: a store that can't be read
    /// hasn't said that nothing is there.
    ///
    /// The first segment says it for all of them. An append is there as a whole or not at all,
    /// and no attempt before it had fewer segments. A store that is too slow for the whole
    /// append can still say this in time. If it is too slow for that one, each further call may
    /// take longer.
    async fn read_back(
        &mut self,
        first: &Segment,
        attempt: u64,
        pause: &mut Duration,
    ) -> Result<Found, NotDurable> {
        let (store, state) = (self.writer.store.clone(), self.writer.state.clone());
        let mut patience = PATIENCE;
        loop {
            let read = store.segments(self.writer.log, first.number, first.body.len());
            let error = match self.answer(patience, read).await {
                Ok(Ok(page)) => {
                    return Ok(match page.first() {
                        None => Found::Nothing,
                        Some(found) if found == first => Found::Ours,
                        Some(found) => {
                            let claim = (found.begins == Begins::Claim).then_some(&found.body);
                            let claim = claim.and_then(|body| Claim::read(body).ok());
                            Found::Others(claim.map(|claim| claim.owner))
                        }
                    });
                }
                // This server writes only what it can read, so this is somebody else's. The store
                // would say the same each time.
                Ok(Err(error)) if is_unreadable(&error) => {
                    return Ok(Found::Others(None));
                }
                Ok(Err(error)) => format!("{error:#}"),
                Err(why) => {
                    patience = longer(patience);
                    why
                }
            };
            self.failed("read", attempt, &error);
            self.rest(pause).await;
            if let Some(reason) = state.stopped() {
                return Err(NotDurable::Stopped(reason));
            }
        }
    }

    /// Stop all writers at once, because `sign` shows that another server has the log. Which one
    /// it is can take long to find out, and nothing may be served meanwhile.
    fn replaced(&mut self, sign: &'static str, by: Option<Uuid>) -> StopReason {
        if by.is_none() {
            self.owner_unknown = Some(sign);
        }
        let log = self.writer.log;
        self.writer.state.stop(StopReason::Replaced { log, by })
    }

    /// Say in the log output who has the log now, after `sign` has shown that it isn't this
    /// server. Nobody waits for this but a shutdown.
    async fn report_owner(&self, sign: &str) {
        let log = self.writer.log;
        let error = match timeout(PATIENCE, self.writer.store.logs()).await {
            Ok(Ok(rows)) => match rows.iter().find(|row| row.log == log) {
                Some(row) if row.owner == self.writer.owner => {
                    tracing::error!(
                        log,
                        sign,
                        "this server has stopped as if another one had taken over a log of the \
                         fast path, but the log is still its own. Please report this, because \
                         it is a defect"
                    );
                    return;
                }
                Some(row) => {
                    let owner = row.owner;
                    tracing::error!(log, %owner, "this one has taken over a log of the fast path");
                    return;
                }
                None => "the store doesn't know the log".to_owned(),
            },
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => no_answer(PATIENCE),
        };
        tracing::warn!(
            log,
            error,
            "who has taken over a log of the fast path can't be read"
        );
    }

    /// Bring a durable batch into memory in the order of the log, and answer each entry once it
    /// is there.
    async fn apply(&mut self, batch: Batch, begins: &[u64]) -> Result<(), StopReason> {
        let (log, trim) = (self.writer.log, batch.trim);
        let (records, changes) = batch.into_parts();
        let (of_records, begins) = begins.split_at(records.len());
        let mut stopped = None;
        for (index, (record, from)) in records.iter().zip(of_records).enumerate() {
            let applied = self.writer.residents.table(log).apply(*from, record);
            if let Err(mismatch) = applied {
                let why = mismatch.to_string();
                stopped.get_or_insert(StopReason::Diverged { log, why });
            }
            // While nobody can write visibility records, an append can have thousands of these.
            if index % AT_ONCE == AT_ONCE - 1 {
                yield_now().await;
            }
        }
        for (index, (waiting, from)) in changes.into_iter().zip(begins).enumerate() {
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
        if let Some(trim) = trim {
            let mut table = self.writer.residents.table(log);
            table.tail.begins_at(trim.first_segment);
            report_tail(&self.label, &table.tail);
        }
        stopped.map_or(Ok(()), Err)
    }

    fn failed(&mut self, kind: &'static str, attempt: u64, error: &str) {
        let label = self.label.clone();
        counter!(LOG_APPEND_FAILURES_TOTAL, "log" => label, "kind" => kind).increment(1);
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

    /// Count an append of `segments` that is durable now, with which `changes` changes count, and
    /// whose first attempt was sent at `begun`.
    fn count(&mut self, segments: &[Segment], changes: usize, begun: Instant) {
        let (bytes, now) = (bytes_of(segments), Instant::now());
        self.ended = Some(now);
        let label = || self.label.clone();
        let seconds = (now - begun).as_secs_f64();
        histogram!(LOG_APPEND_SECONDS, "log" => label()).record(seconds);
        histogram!(LOG_APPEND_CHANGES, "log" => label()).record(changes as f64);
        histogram!(LOG_APPEND_BYTES, "log" => label()).record(bytes as f64);
        let mut table = self.writer.residents.table(self.writer.log);
        for segment in segments {
            table.tail.grows(segment);
        }
        report_tail(&self.label, &table.tail);
    }
}

fn bytes_of(segments: &[Segment]) -> usize {
    segments.iter().map(|segment| segment.body.len()).sum()
}

/// Say how much a log holds.
pub(crate) fn report_tail(log: &str, tail: &Tail) {
    gauge!(LOG_TAIL_BYTES, "log" => log.to_owned()).set(tail.bytes() as f64);
    gauge!(LOG_TAIL_SEGMENTS, "log" => log.to_owned()).set(tail.segments() as f64);
}

/// The segments of the appends that `batch` takes, from number `first` on, and for each record
/// from which number on the log has to be kept for it.
fn lay_out(first: u64, batch: &Batch) -> (Vec<Vec<Segment>>, Vec<u64>) {
    let bytes: usize = batch.frames().map(Bytes::len).sum();
    if bytes <= APPEND_BYTES {
        // Several segments can go in several transactions, and the rows of the other tables
        // only go with the last. So no record may count before that.
        let mut layout = if bytes > VALUE_BYTES && batch.frames().nth(1).is_some() {
            Layout::several(first, bytes)
        } else {
            Layout::new(first, bytes)
        };
        let begins = batch.frames().map(|frame| layout.frame(frame)).collect();
        return (vec![layout.segments()], begins);
    }
    // One record that is larger than an append. It is alone.
    let mut appends = Vec::new();
    let mut next = first;
    for piece in batch.frames().flat_map(|frame| frame.chunks(APPEND_BYTES)) {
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

/// How long the next call may take after one that was given up at `patience`, if it can't ask for
/// less than that one.
pub(crate) fn longer(patience: Duration) -> Duration {
    (2 * patience).min(MOST_PATIENCE)
}

/// What there is to say of a call of the store that was given up after this time.
pub(crate) fn no_answer(after: Duration) -> String {
    format!("no answer after {}s", after.as_secs())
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
