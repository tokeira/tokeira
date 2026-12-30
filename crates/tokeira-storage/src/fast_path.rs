//! What the fast path keeps in the store, and the interface to it.
//!
//! The fast path runs short-lived workflows on one server. Their changes go to a few logs,
//! many in one write. A workflow that is still there when the log's start reaches its changes
//! is copied to a table of its own, and the log is trimmed. So the store holds:
//!
//! - **the logs**, each with a row that names its owner, and with segments that are numbered
//!   without a gap;
//! - **stored runs**, in one table while they still have something to do and in another once
//!   they have finished and owe nothing, and with a third for the parts of large ones;
//! - **the last run of each workflow ID**, by which a start decides.
//!
//! This module knows nothing of what the bytes say. Records, copies and the decisions about
//! them belong to the fast path itself.
//!
//! # Only the owner writes
//!
//! Every write is part of an [`Append`], and an append checks three things in the statement that
//! writes:
//!
//! - **The log's row names the server.** This stops one that was replaced before the statement
//!   began, however long ago.
//! - **The number of the segment is free.** This stops one that was replaced while the statement
//!   ran: a new owner writes its claim at the very number that the owner before would use next,
//!   and DSQL refuses the later of two transactions that write one key.
//! - **The log doesn't begin after that number.** This stops an attempt of the owner itself that
//!   nobody waits for any more. DSQL can run it long after the caller has given it up, with a
//!   snapshot of that later moment. By then the same append may have been sent again, and its
//!   runs deleted.
//!
//! None is enough without the others. Trimming frees the numbers of old segments, so a server
//! that slept for an hour would find its number free, and so would the late attempt.
//!
//! Taking over has two steps, [`FastPathStore::take_over`] and [`FastPathStore::claim`], and the
//! second comes only after the first is durable. From the first on, the owner before can begin
//! no append. Then the new owner reads the log to its end, and the claim goes right after the
//! last segment that it has read. At most the one append that was under way can still take that
//! number. Then the new owner reads that too, and the claim goes after it. So once the claim is
//! there, its owner has read everything before it, and nobody else can have written since.
//!
//! Both steps can arrive late as well. So the first says whom it replaces, and changes nothing
//! once the log names somebody else. And the second says its number, under the same three
//! conditions as an append.
//!
//! # Two stores
//!
//! `DsqlFastPathStore` keeps this in Aurora DSQL, and [`InMemoryFastPathStore`] in memory, for a
//! server whose whole store is in memory and for tests. The second one is the stricter. DSQL
//! says nothing when an update or a deletion finds no row, so a wrong guess of the caller would
//! pass there without a trace. In memory it fails.
//!
//! Neither has a deadline of its own. A caller that gives up on a write learns nothing about it,
//! and goes on as after [`AppendError::Unknown`].

use std::{collections::HashSet, fmt::Debug, num::TryFromIntError};

use anyhow::Result;
use async_trait::async_trait;
use time::{OffsetDateTime, macros::datetime};
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

use crate::{codec::UnknownStoredForm, value_parts::PART_BYTES};

mod memory;
#[cfg(test)]
mod tests;

pub use memory::InMemoryFastPathStore;
#[cfg(any(test, feature = "test-support"))]
pub use memory::faults::{Call, Fault, Faults, Step};

/// How many logs a store has. A run belongs to the same log for as long as it exists, so the
/// number can't change while a store has runs. Each row says it, and a server that finds
/// another number leaves the store alone.
pub const LOGS: u8 = 4;

/// The newest form of a record or a row that this release writes. A claim raises the number in
/// the log's row to it, and an older release that finds a number it doesn't know leaves the
/// store alone.
pub const FORMAT: u16 = 1;

/// The most bytes of one value: a segment, a stored run without its parts, a part, or what is
/// kept of a last run. DSQL refuses a value of 1 MiB.
pub const VALUE_BYTES: usize = PART_BYTES;

/// The most bytes that one append writes, all values together. DSQL refuses a transaction over
/// 10 MiB, and counts more than the values.
pub const APPEND_BYTES: usize = 8 * 1024 * 1024;

/// The most rows that one append writes or deletes, trimmed segments included. DSQL refuses a
/// transaction over 3,000 rows, each time it is sent.
pub const APPEND_ROWS: usize = 2_500;

/// The most segments that one append trims.
pub const TRIM_SEGMENTS: usize = 1_000;

/// About how many bytes of stored runs one page has. A page has at least one run.
pub const PAGE_BYTES: usize = 8 * 1024 * 1024;

/// How often each step of taking a log over is tried again when another transaction was in its
/// way.
///
/// The first step meets the appends of an owner that is busy, because one that trims writes the
/// log's row too. Such an append takes several times as long as the step, so a few attempts are
/// nearly always enough. The second step meets at most the one append that was under way.
pub(crate) const TAKE_OVER_RETRIES: u32 = 20;

/// Before the time of every stored run.
pub(crate) const BEFORE_ALL: OffsetDateTime = datetime!(0001-01-01 00:00 UTC);

/// The logs, the stored runs and the last run of each workflow ID.
///
/// A read says nothing about whether the caller owns a log. A caller that must know has just
/// written.
///
/// Some reads give a page at a time. A page can end anywhere after its first row, however much
/// room is left in it. Only an empty one says that nothing is left. A limit is at least 1.
///
/// If a row is one that this release can't read, [`is_unreadable`] tells the error from those
/// after which a read can be tried again.
#[async_trait]
pub trait FastPathStore: Send + Sync + Debug {
    /// The rows of all logs. Empty for a store that has none yet.
    ///
    /// The caller compares [`LogRow::logs`] and [`LogRow::format`] with what it knows before it
    /// takes anything over.
    async fn logs(&self) -> Result<Vec<LogRow>>;

    /// Make `owner` the owner of `log` in place of `previous`. `None` stands for a log that the
    /// store doesn't have yet, which is then created.
    ///
    /// Nothing changes if the log names somebody else by now, or if its [`LogRow::format`] is
    /// newer than [`FORMAT`]. So a call that arrives late can't take the log from a server that
    /// came after. If the log names `owner` already, the call has done its work before, and can
    /// be repeated.
    ///
    /// Gives the row as it is afterwards, whose [`LogRow::owner`] says who has the log. If that
    /// is `owner`, the previous one can begin no append any more.
    ///
    /// `owner` stands for one period of ownership. Each start makes a new one, and uses it again
    /// only to repeat its own calls. If one came back, a call that arrives late could still take
    /// the log, because the log would name the very owner that the call was to replace.
    ///
    /// `previous` comes from [`Self::logs`], and only a server that still holds the claim of the
    /// node after that read may use it. One that slept before the read could find a server there
    /// that came after it.
    async fn take_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Result<LogRow>;

    /// Write the claim segment at `number`, under the conditions of an append, and raise the
    /// log's format to [`FORMAT`]. The owner's next append begins with the number after it.
    ///
    /// The caller has taken the log over and has then read it from [`LogRow::first_segment`] on,
    /// without a gap and until a page was empty. `number` is the one after the last segment.
    /// After [`AppendError::Taken`], as after [`AppendError::Unknown`], the caller reads on from
    /// `number`. If its own claim is there, it is done. Otherwise it tries the number after the
    /// last one again, which is the same if nothing is there. So an attempt that arrives late
    /// meets its own number, and the log never has two claims of one server.
    async fn claim(
        &self,
        log: u8,
        owner: Uuid,
        number: u64,
        claim: &[u8],
    ) -> Result<(), AppendError>;

    /// A page of the segments from `from` on, of about `bytes`. Empty if the log ends before
    /// `from`.
    ///
    /// The numbers of a log have no gap. The caller checks that, because only it knows with
    /// which number the page has to begin. If another server has trimmed the log, the page
    /// begins after `from`.
    ///
    /// A page can come from more than one look at the store. So this is for the owner of the
    /// log, at a time when it doesn't trim. If another server trims the log between two looks,
    /// the page ends before the gap.
    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>>;

    /// Make everything in `append` durable, or none of it.
    ///
    /// [`AppendError::Taken`] always means that the number is written. An append that is durable
    /// already and is sent again fails so, even if another server takes the log over before the
    /// answer. So after that error, as after [`AppendError::Unknown`], the caller reads the log
    /// to learn whose bytes are there.
    ///
    /// A write that begins after another server has taken the log over, or has trimmed the
    /// number, fails as [`AppendError::NotOwner`]. [`AppendError::Unknown`] is also the answer if
    /// a row exists and the number isn't written, and by then the log has another owner or begins
    /// after the number. Neither of the two says that the append never became durable.
    ///
    /// A caller can give up on this call and send the same append again. If the first one
    /// arrives later, it finds its number taken or trimmed, and changes nothing.
    async fn append(&self, append: Append<'_>) -> Result<(), AppendError>;

    /// What the last run of each workflow ID was, in the order asked.
    ///
    /// Each ID is answered by itself. If one append changes two of them, the answer can have one
    /// from before it and one from after it.
    async fn last_runs(&self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>>;

    /// One stored run, active or finished, with its parts.
    async fn run(&self, run: RunKey) -> Result<Option<StoredRunRow>>;

    /// A page of the active runs of `log` after `after`, by when they need something, with their
    /// parts. It has at most `limit` runs and about [`PAGE_BYTES`].
    async fn active_runs(
        &self,
        log: u8,
        after: Option<ActiveCursor>,
        limit: usize,
    ) -> Result<Vec<StoredRunRow>>;

    /// A page of the finished runs of `log` whose retention has ended by `until`, the earliest
    /// first. The next page is the same call, once these are deleted.
    async fn runs_to_delete(
        &self,
        log: u8,
        until: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<FinishedRow>>;

    /// A page of the stored runs of `namespace`, active and finished, for its deletion. The next
    /// page is the same call, once these are deleted.
    async fn runs_of(&self, namespace: NamespaceId, limit: usize) -> Result<Vec<FinishedRow>>;

    /// About when the retention of the next finished run ends, over all logs.
    ///
    /// This is a hint for the server that owns the logs. Each log is looked at by itself, so a
    /// run that is stored or deleted meanwhile may count or not.
    async fn next_deletion(&self) -> Result<Option<OffsetDateTime>>;
}

/// The row of a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogRow {
    /// Which log this is, from 0 on.
    pub log: u8,
    /// How many logs the store has.
    pub logs: u16,
    /// The newest form that any record or row of the log has.
    pub format: u16,
    /// Who may write. Each start of a server has another one.
    pub owner: Uuid,
    /// Where the log begins. What was below is deleted.
    pub first_segment: u64,
    /// How many workflows ran as of the segment before `first_segment`.
    pub running: u64,
    /// The bytes that these took in memory.
    pub running_bytes: u64,
}

/// One segment of a log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    /// Its number in the log.
    pub number: u64,
    /// What the body begins with.
    pub begins: Begins,
    /// At most [`VALUE_BYTES`].
    pub body: Vec<u8>,
}

/// What a segment's body begins with. The bytes don't say it, because a workflow's payload
/// could imitate them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Begins {
    /// A new frame.
    Frame,
    /// The rest of the frame in the segment before.
    Rest,
    /// A new owner's claim, which is the whole body.
    Claim,
}

/// The hash of a workflow ID with its namespace and its kind of execution. The caller makes it.
/// Two IDs can have one hash, so the caller compares the ID that the body of the row repeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IdHash(pub Uuid);

/// Everything one append makes durable, or none of it.
///
/// It names each row once. PostgreSQL applies only one change if two parts of a statement touch
/// the same row, and doesn't say which. So the caller merges what it has for a run or for a
/// workflow ID. Only [`DeleteRun::last_run`] can name the same row more than once.
#[derive(Clone, Copy, Debug)]
pub struct Append<'a> {
    /// The log that the segments go to, and that every stored run here belongs to.
    pub log: u8,
    /// Who writes.
    pub owner: Uuid,
    /// The number of the first segment, which is the one after the log's newest.
    pub first: u64,
    /// At least one, numbered from `first` on without a gap.
    pub segments: &'a [Segment],
    /// Copies of runs.
    pub stored: &'a [StoreRun],
    /// Parts of runs that are too large for one row. They needn't be of a run in `stored`: the
    /// row that makes them count can come with a later append. That one deletes the versions
    /// which these replace, so a part never has more than two.
    pub parts: &'a [RunPart],
    /// Runs, or parts of runs, that go.
    pub deleted: &'a [DeleteRun],
    /// Delete the oldest segments, at most [`TRIM_SEGMENTS`], and record what the log now starts
    /// with.
    pub trim: Option<Trim>,
}

/// Where a log begins from now on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Trim {
    /// Where the log began until now, its [`LogRow::first_segment`]. The segments from here up to
    /// the new one are deleted, and each counts as a row of the append.
    pub from: u64,
    /// The new [`LogRow::first_segment`], at most the append's own first number.
    pub first_segment: u64,
    /// The new [`LogRow::running`].
    pub running: u64,
    /// The new [`LogRow::running_bytes`].
    pub running_bytes: u64,
}

/// The two tables of stored runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RunTable {
    /// Runs that still have something to do.
    Active,
    /// Runs that have finished and owe nothing.
    Finished,
}

/// Which table a stored run is in, with the time by which that table is ordered. The store
/// keeps times in microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// Among the runs that still have something to do.
    Active {
        /// When the run needs something next.
        due_at: OffsetDateTime,
    },
    /// Among the runs that have finished and owe nothing.
    Finished {
        /// When its retention ends.
        delete_at: OffsetDateTime,
    },
}

impl Place {
    /// The table.
    #[must_use]
    pub fn table(self) -> RunTable {
        match self {
            Self::Active { .. } => RunTable::Active,
            Self::Finished { .. } => RunTable::Finished,
        }
    }

    /// The time by which the table is ordered.
    #[must_use]
    pub fn at(self) -> OffsetDateTime {
        match self {
            Self::Active { due_at } => due_at,
            Self::Finished { delete_at } => delete_at,
        }
    }
}

/// A copy of a run, to be stored. It belongs to the log of the append.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRun {
    /// The run.
    pub run: RunKey,
    /// Its namespace.
    pub namespace: NamespaceId,
    /// Of which of its changes this is the state.
    pub version: u64,
    /// Where the copy goes.
    pub place: Place,
    /// How many parts the run has beside this row. 0 for a run that fits into it.
    pub parts: u16,
    /// The run, or what of it isn't in the parts, at most [`VALUE_BYTES`].
    pub body: Vec<u8>,
    /// Where the copy is that this one replaces. The caller knows it, because it wrote that one
    /// or read it.
    pub replaces: Option<RunTable>,
    /// The new row of the run's workflow ID, if this run is the ID's last and the row changes.
    pub last_run: Option<StoreLastRun>,
}

/// What a start will find for a workflow ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreLastRun {
    /// The workflow ID.
    pub id: IdHash,
    /// What a start decides by, at most [`VALUE_BYTES`].
    pub body: Vec<u8>,
    /// Whether the ID has a row already.
    pub replaces: bool,
}

/// One part of a run that is too large for its row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunPart {
    /// The run.
    pub run: RunKey,
    /// The place of this part among the run's parts, from 0 on.
    pub part: u16,
    /// The version of the copy that wrote it. A newer copy writes only the parts that changed,
    /// so the parts of one run can have different ones.
    pub version: u64,
    /// At most [`VALUE_BYTES`].
    pub body: Vec<u8>,
}

/// The key of a part among those of its run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartKey {
    /// [`RunPart::part`].
    pub part: u16,
    /// [`RunPart::version`].
    pub version: u64,
}

/// The rows of a run that go. Its copy and its parts have to exist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRun {
    /// The run.
    pub run: RunKey,
    /// The table with its copy, or `None` if only parts go that no copy names any more.
    pub copy: Option<RunTable>,
    /// Parts of the run.
    pub parts: Vec<PartKey>,
    /// The run's workflow ID and a run. The ID's row goes if it names that run, and otherwise
    /// stays as it is. So a caller that doesn't know which run the row names can't take the row
    /// of another one. Several runs of one ID can go in one append, each with the ID, if no copy
    /// in it writes the ID's row.
    ///
    /// It is the deleted run, or an older one of the ID if the deleted run was the ID's last and
    /// wasn't stored itself. Once the last run is deleted, a start finds nothing for the ID,
    /// whatever older runs there are (`DeleteWorkflowExecution`,
    /// `service/history/shard/context_impl.go @ v1.32.0`).
    pub last_run: Option<(IdHash, RunKey)>,
}

/// What a start decides by for one workflow ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LastRunRow {
    /// The ID's last run.
    pub run: RunKey,
    /// [`StoreLastRun::body`].
    pub body: Vec<u8>,
}

/// A stored run with everything that belongs to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRunRow {
    /// The run.
    pub run: RunKey,
    /// The log that it belongs to.
    pub log: u8,
    /// Its namespace.
    pub namespace: NamespaceId,
    /// [`StoreRun::version`].
    pub version: u64,
    /// The table that has it.
    pub place: Place,
    /// Its parts by number and then by version, of the numbers below [`StoreRun::parts`]. Beside
    /// the version that the body names, a number can have one of a later copy that isn't
    /// complete.
    pub parts: Vec<RunPart>,
    /// [`StoreRun::body`].
    pub body: Vec<u8>,
}

impl StoredRunRow {
    /// Where the page after this run begins. `None` for a finished run, which no page has.
    #[must_use]
    pub fn cursor(&self) -> Option<ActiveCursor> {
        match self.place {
            Place::Active { due_at } => Some(ActiveCursor {
                due_at,
                run: self.run,
            }),
            Place::Finished { .. } => None,
        }
    }
}

/// The place of a run among the active ones of its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ActiveCursor {
    /// When it needs something.
    pub due_at: OffsetDateTime,
    /// The run, among those that need something at the same moment.
    pub run: RunKey,
}

/// A stored run as its deletion needs it. The parts are named and not read, because a large
/// run has many MiB of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinishedRow {
    /// The run.
    pub run: RunKey,
    /// The log that it belongs to. Only an append to that one may delete it.
    pub log: u8,
    /// Its namespace.
    pub namespace: NamespaceId,
    /// [`StoreRun::version`].
    pub version: u64,
    /// The table that has it. Always the finished one, except for the runs of a namespace.
    pub place: Place,
    /// Every part that the store has of it, also those that its body doesn't name.
    pub parts: Vec<PartKey>,
    /// [`StoreRun::body`], which says the workflow ID.
    pub body: Vec<u8>,
}

/// Why an append or a claim didn't succeed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AppendError {
    /// The log names another owner.
    ///
    /// It may also have moved past this attempt, and begin after its number. Only an attempt
    /// that nobody waits for can meet that, because the owner trims no further than it has
    /// written.
    #[error("another server owns the log")]
    NotOwner,
    /// The segment number is written already, perhaps by an earlier attempt of this server.
    #[error("the number of the segment is taken")]
    Taken,
    /// A stored run, a part or a last-run row that was taken for new exists already, and the
    /// append isn't durable.
    #[error("a row that was taken for new exists already")]
    RowExists,
    /// DSQL won't take these bytes, whoever sends them and whenever.
    #[error("the store refuses the content: {0}")]
    Refused(String),
    /// It may or may not have become durable.
    #[error("whether the write became durable isn't known: {0}")]
    Unknown(String),
}

/// Whether `error`, from a read of a [`FastPathStore`], says that a row is there and this release
/// can't read it: its form is unknown, or it has a number that no release writes there.
///
/// The store says the same each time, so nobody should ask again. Any other error says nothing
/// about the rows.
pub fn is_unreadable(error: &anyhow::Error) -> bool {
    UnknownStoredForm::in_chain(error).is_some()
        || error.chain().any(|cause| cause.is::<TryFromIntError>())
}

/// `value` as a column for large numbers holds it, if it does.
pub(crate) fn large(value: u64, what: &str) -> Result<i64, AppendError> {
    i64::try_from(value).map_err(|_| AppendError::Refused(format!("{what} is {value}")))
}

/// `value` as a column for small numbers holds it, if it does.
pub(crate) fn small(value: u16, what: &str) -> Result<i16, AppendError> {
    i16::try_from(value).map_err(|_| AppendError::Refused(format!("{what} is {value}")))
}

/// Refuse a claim that DSQL would refuse each time, and give its number as DSQL holds it.
pub(crate) fn check_claim(number: u64, claim: &[u8]) -> Result<i64, AppendError> {
    let bytes = claim.len();
    if bytes > VALUE_BYTES {
        return Err(AppendError::Refused(format!("a claim has {bytes} bytes")));
    }
    large(number, SEGMENT_NUMBER)
}

/// What an error calls the numbers that DSQL has less room for than this code.
pub(crate) const SEGMENT_NUMBER: &str = "the number of a segment";
pub(crate) const VERSION_OF_A_RUN: &str = "the version of a stored run";
pub(crate) const PARTS: &str = "the number of a run's parts";
pub(crate) const PART: &str = "the number of a part";
pub(crate) const RUNNING: &str = "the number of running workflows";
pub(crate) const RUNNING_BYTES: &str = "the size of the running workflows";

impl Append<'_> {
    /// Refuse what DSQL would refuse each time, and what it would do wrong without a word.
    ///
    /// Both stores call this first, so the one in memory takes nothing that the other wouldn't.
    pub(crate) fn check(&self) -> Result<(), AppendError> {
        let refuse = |why: String| Err(AppendError::Refused(why));
        if self.segments.is_empty() {
            return refuse("an append has at least one segment".into());
        }
        let mut next = Some(self.first);
        for segment in self.segments {
            let number = segment.number;
            if next != Some(number) {
                return refuse(format!(
                    "segment {number} stands in an append from {} on, and leaves a gap",
                    self.first
                ));
            }
            next = number.checked_add(1);
        }
        self.numbers()?;

        let mut trimmed = 0;
        if let Some(trim) = self.trim {
            if trim.first_segment > self.first {
                return refuse(format!(
                    "a log that begins at {} would not hold its new segment {}",
                    trim.first_segment, self.first
                ));
            }
            let Some(segments) = trim.first_segment.checked_sub(trim.from) else {
                return refuse(format!(
                    "a log that begins at {} can't begin at {} again",
                    trim.from, trim.first_segment
                ));
            };
            trimmed = usize::try_from(segments).unwrap_or(usize::MAX);
            if trimmed > TRIM_SEGMENTS {
                return refuse(format!("the append trims {trimmed} segments"));
            }
        }

        let mut bytes = 0;
        for body in self.bodies() {
            if body.len() > VALUE_BYTES {
                return refuse(format!("a value has {} bytes", body.len()));
            }
            bytes += body.len();
        }
        if bytes > APPEND_BYTES {
            return refuse(format!("the append has {bytes} bytes"));
        }

        // Several runs of one workflow ID can go at once, each with the ID. The ID's row goes at
        // most once, with the one that it names.
        let gone = self.deleted.iter().filter_map(|gone| gone.last_run);
        let last_runs: HashSet<_> = gone.map(|(id, _)| Row::LastRun(id)).collect();
        let mut rows = HashSet::new();
        for row in self.rows().chain(last_runs) {
            if !rows.insert(row) {
                return refuse(format!("the append names {row:?} twice"));
            }
        }
        // A trim writes the log's row as well.
        let rows = rows.len() + self.segments.len() + trimmed + usize::from(self.trim.is_some());
        if rows > APPEND_ROWS {
            return refuse(format!("the append touches {rows} rows"));
        }
        Ok(())
    }

    /// Refuse a number or a time that its column can't hold.
    fn numbers(&self) -> Result<(), AppendError> {
        for segment in self.segments {
            large(segment.number, SEGMENT_NUMBER)?;
        }
        if let Some(trim) = self.trim {
            large(trim.running, RUNNING)?;
            large(trim.running_bytes, RUNNING_BYTES)?;
        }
        for run in self.stored {
            large(run.version, VERSION_OF_A_RUN)?;
            small(run.parts, PARTS)?;
            let at = run.place.at();
            if at <= BEFORE_ALL {
                return Err(AppendError::Refused(format!(
                    "a stored run has the time {at}"
                )));
            }
        }
        for part in self.parts {
            large(part.version, VERSION_OF_A_RUN)?;
            small(part.part, PART)?;
        }
        for key in self.deleted.iter().flat_map(|gone| &gone.parts) {
            large(key.version, VERSION_OF_A_RUN)?;
            small(key.part, PART)?;
        }
        Ok(())
    }

    /// Every value that the append writes.
    fn bodies(&self) -> impl Iterator<Item = &[u8]> {
        let segments = self.segments.iter().map(|segment| &segment.body);
        let runs = self.stored.iter().map(|run| &run.body);
        let last_runs = self.stored.iter().filter_map(|run| run.last_run.as_ref());
        let parts = self.parts.iter().map(|part| &part.body);
        segments
            .chain(runs)
            .chain(last_runs.map(|last| &last.body))
            .chain(parts)
            .map(Vec::as_slice)
    }

    /// Every row that the append writes or deletes, besides those of the log and those that go
    /// with [`DeleteRun::last_run`].
    fn rows(&self) -> impl Iterator<Item = Row> {
        let stored = self.stored.iter().flat_map(|run| {
            let table = run.place.table();
            let moved_from = run.replaces.filter(|from| *from != table);
            let last_run = run.last_run.as_ref().map(|last| Row::LastRun(last.id));
            [Some(table), moved_from]
                .into_iter()
                .flatten()
                .map(|table| Row::Run(table, run.run))
                .chain(last_run)
        });
        let parts = self.parts.iter().map(|part| {
            let key = PartKey {
                part: part.part,
                version: part.version,
            };
            Row::Part(part.run, key)
        });
        let deleted = self.deleted.iter().flat_map(|gone| {
            let copy = gone.copy.map(|table| Row::Run(table, gone.run));
            let parts = gone.parts.iter().map(|key| Row::Part(gone.run, *key));
            copy.into_iter().chain(parts)
        });
        stored.chain(parts).chain(deleted)
    }
}

/// The key of one row, whatever its table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Row {
    Log(u8),
    Segment(u8, u64),
    Run(RunTable, RunKey),
    Part(RunKey, PartKey),
    LastRun(IdHash),
}
