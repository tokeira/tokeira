//! What the logs say: the records, and how they lie in the segments.
//!
//! A [`Record`] says what one run became, or what has happened to its copy in the store. The
//! CHASM engine has computed everything by then. The nodes carry their versions and their tasks,
//! and their data holds each time and each identifier that a step came up with. So a reader
//! needs no clock and no randomness, and gets the same runs each time.
//!
//! **A change says what it adds.** Each step of a workflow writes its data anew, with the whole
//! history in it. Most of that was there before. The history comes first in the data and only
//! grows, so a [`NodeChange`] has the number of bytes that the data shares with what it was, and
//! what follows them. It also says how long the data was, and a reader that has something else
//! before it stops instead of making up a history.
//!
//! **Only a run's first change says whose run it is.** The others name it by its key, which is
//! what the store and memory go by. The namespace, the workflow ID and the run ID would
//! otherwise take a good part of every small change.
//!
//! # Frames
//!
//! In the log a record is a frame:
//!
//! | Bytes | |
//! |---|---|
//! | 4 | how many follow, little endian |
//! | 1 | the form of the record, today 1 |
//! | the rest | the record, as `postcard` writes it |
//!
//! Each frame says its form by itself. The row of a log names the newest one that the log has,
//! and the claim that came before a frame may be trimmed.
//!
//! A log is one frame after the other, cut into segments. A frame may begin anywhere in a
//! segment and run on into the next, and a very large one into the next append. How a segment
//! begins is in its row ([`Begins`]). A reader that went by the bytes instead could be led
//! astray by a payload that looks like a frame.
//!
//! A server that stops in the middle of a large change leaves a frame without an end. The next
//! segment is then a claim, or begins with another frame, and either says that the rest never
//! comes ([`FrameReader`]).
//!
//! What the writer sends as one append of more than one segment is one frame, too: a frame of
//! form 0, whose content is the frames of the records. For the writer may have to send the
//! segments in several transactions, and what the append does to other tables goes with the
//! last. If the server stops in between, no record of it may count, because one that says that
//! a run is stored or deleted would not be true ([`Layout::several`]).
//!
//! The recorded files in `testdata/` hold one frame of each kind. A release has to read what the
//! ones before it wrote, so a file is never changed, and a new form gets files of its own.

use std::{borrow::Cow, collections::BTreeMap, ops::Deref};

use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize, Serializer};
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata};
use tokeira_runtime::fingerprint32;
use tokeira_storage::{
    NodeWrite,
    fast_path::{Begins, FORMAT, LOGS, PartKey, RunTable, Segment, VALUE_BYTES},
};
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// The bytes of a frame that say how many follow.
const LENGTH_BYTES: usize = 4;

/// The form of the records and of the stored runs that this release writes, as each says it.
pub(crate) const FORM: u8 = {
    assert!(
        FORMAT <= u8::MAX as u16,
        "a frame has one byte for its form"
    );
    FORMAT as u8
};

/// What a frame says in place of a form if it holds other frames. No format gets this number.
const SEVERAL: u8 = 0;

/// The nodes of one run, by their encoded paths. The root's is empty.
pub type Nodes = BTreeMap<Vec<u8>, ChasmNode>;

/// The path of the root node.
pub(crate) const ROOT: &[u8] = b"";

/// Whether a run with this root has ended.
pub(crate) fn has_ended(root: &NodeMetadata) -> bool {
    root.lifecycle_state.is_some_and(LifecycleState::is_closed)
}

/// One entry of a log. It is about a workflow run, or about the callback deliveries of one,
/// which are an execution of their own with a run key of their own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record<'a> {
    /// A run changed.
    #[serde(borrow)]
    Change(Change<'a>),
    /// A run began.
    Create(Create<'a>),
    /// A run closed and the next one of its chain began, both or neither.
    CloseAndStart {
        /// The change that closes the run.
        close: Change<'a>,
        /// The next run.
        start: Create<'a>,
    },
    /// Some parts of a copy that takes several appends are in the store. They count once the
    /// `Stored` of the same version comes. If that never does, this says what is left over.
    /// Parts of other versions that were left over before went with the same append.
    StoredPart {
        /// The run.
        run: RunKey,
        /// The version that is being copied.
        version: u64,
        /// The numbers of the parts.
        parts: Vec<u16>,
    },
    /// The store has a copy of a run, and no other parts of the run than those of the copy.
    Stored {
        /// The run.
        run: RunKey,
        /// The copy.
        copy: StoredCopy,
        /// Whether the row of the run's workflow ID was written with it, and so names this run.
        /// It is, unless a later run had begun by then. The copy itself can't say that, because
        /// it can be of a time when this one still ran.
        last_run: bool,
        /// Whether the visibility record of a finished run still has to be written. The log
        /// then needs this record until it is.
        visibility_owed: bool,
    },
    /// All of a run, because the store refused its rows. The log needs nothing before it.
    Whole(Whole<'a>),
    /// A run is gone. Neither its key nor the namespace says anything about the workflow.
    ///
    /// Three of these occur: of a workflow (it has `visibility_in`), of callback deliveries of
    /// which one still waits (they have `ran`), and of deliveries that are over (neither).
    Deleted {
        /// The run.
        run: RunKey,
        /// If the run still ran, how many bytes of data all its nodes had. `None` if it had
        /// ended before, as every workflow has by then.
        ///
        /// The callback deliveries of a workflow go with it, and one of them can still wait for
        /// its next attempt. A deletion doesn't wait for it, as v1.32.0 doesn't
        /// (`deleteExecution` in `service/history/transfer_queue_task_executor_base.go @
        /// v1.32.0` waits only for the task that closes the workflow). Nobody else could say
        /// what they take with them.
        ///
        /// These are the bytes of the run as it is when it goes. The store's copy can be older.
        /// So whoever has read the run there adds what the changes after that copy have added:
        /// with a copy of 100 bytes and changes of 40 more behind it, this is 140. Memory can't
        /// find a mistake in it, because it doesn't have such a run.
        ///
        /// If the record of a deletion is written once more at the end of the log, that one says
        /// `None`. The first one has taken the run off the count.
        ran: Option<u64>,
        /// The namespace whose visibility record of this run still has to be removed. A workflow
        /// has it. Callback deliveries have `None`, because they have no such record.
        ///
        /// It is for the visibility writer, and memory has no use for it. After a restart this
        /// record can be all that is left of the run, and the primary key of the visibility
        /// tables begins with the namespace. A look by the run's key alone isn't enough: while
        /// the first insert of a server that was replaced is still under way, it finds no row,
        /// and that insert would then bring the deleted workflow back on the lists.
        ///
        /// The archetype, which is in that key too, is always that of a workflow. If the record
        /// of the deletion is written once more, that one keeps the namespace.
        visibility_in: Option<NamespaceId>,
    },
    // The next number is 7. It is kept for the changes of a run whose copy can't be read: all of
    // them as they are in the log, in one record at its end, with the version of the copy that they
    // come after. Without it such a run holds the log's beginning until somebody repairs it.
    // Nothing writes it yet.
}

/// What became of a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change<'a> {
    /// The run.
    pub run: RunKey,
    /// One more than before the change. A run begins with version 1.
    pub version: u64,
    /// If the run ends with this change, how many bytes of data all its nodes had before.
    /// `None` for every other change, also for one of a run that has ended already.
    ///
    /// The change names only the nodes that it touches, and what it began from can lie before
    /// the tail. So nobody else could say what a run takes with it that isn't loaded.
    pub closes: Option<u64>,
    /// The nodes that changed. The root is always one of them, because each commit of an
    /// execution writes its state anew. So each change says whether the run runs.
    #[serde(borrow)]
    pub nodes: Vec<NodeChange<'a>>,
}

/// The first change of a run, which gives it version 1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Create<'a> {
    /// The run.
    pub run: RunKey,
    /// Whose run it is.
    pub key: Cow<'a, ExecutionKey>,
    /// The run that the workflow ID's row in the store names once this record is durable, or
    /// `None` if the ID has no row. It is an earlier run. Whoever stores this one, or deletes
    /// that one, has to know.
    ///
    /// The caller says what it has decided by. If an append has written the row since, the
    /// writer sets this right.
    pub last_run_row: Option<RunKey>,
    /// All nodes of the run, the root among them.
    #[serde(borrow)]
    pub nodes: Vec<NodeChange<'a>>,
}

/// A run with everything in it, and with everything that the log has said of its rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Whole<'a> {
    /// The run.
    pub run: RunKey,
    /// Whose run it is.
    pub key: Cow<'a, ExecutionKey>,
    /// Of which of its changes this is the state.
    pub version: u64,
    /// As [`Create::last_run_row`], where the row can name this run too. `None` if this isn't
    /// known to be the last run of its workflow ID.
    pub last_run_row: Option<Option<RunKey>>,
    /// The older copy that the store still has, if there is one.
    pub copy: Option<StoredCopy>,
    /// Parts in the store that no copy names, each with the version that wrote it and its
    /// number. The records that said so can be trimmed once this one is there.
    pub loose_parts: Vec<(u64, u16)>,
    /// All nodes of the run, the root among them.
    #[serde(borrow)]
    pub nodes: Vec<NodeChange<'a>>,
}

/// A copy of a run in the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCopy {
    /// Of which of the run's changes it is the state.
    pub version: u64,
    /// Whether it is in the table of the finished runs, which owe nothing.
    pub finished: bool,
    /// For each of the parts that it has beside its row the version that wrote it, by the
    /// numbers of the parts. A copy goes on using the parts of the one before that didn't
    /// change. Whoever deletes the run has to name all of them.
    pub parts: Vec<u64>,
}

impl StoredCopy {
    /// The table that has it.
    #[must_use]
    pub fn table(&self) -> RunTable {
        if self.finished {
            RunTable::Finished
        } else {
            RunTable::Active
        }
    }

    /// The keys of its parts.
    pub fn part_keys(&self) -> impl Iterator<Item = PartKey> {
        let versions = self.parts.iter().copied();
        (0..)
            .zip(versions)
            .map(|(part, version)| PartKey { part, version })
    }
}

/// What became of one node. Its data is the first `keep` bytes that it had, and then `rest`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeChange<'a> {
    /// Its encoded path in the run.
    #[serde(serialize_with = "raw")]
    pub path: &'a [u8],
    /// Everything about it but its data.
    pub metadata: Cow<'a, NodeMetadata>,
    /// How many bytes of data it had. `None` if there was no such node.
    pub was: Option<u32>,
    /// How many of these it still begins with.
    pub keep: u32,
    /// What follows them. `None` if the node has no data now.
    #[serde(borrow, serialize_with = "raw_or_none")]
    pub rest: Option<&'a [u8]>,
}

/// Bytes in one piece. `serde` would take a slice for a sequence of numbers and hand over each
/// by itself. The result is the same, and takes many times as long.
struct Raw<'a>(&'a [u8]);

impl Serialize for Raw<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

fn raw<S: Serializer>(bytes: &&[u8], serializer: S) -> Result<S::Ok, S::Error> {
    Raw(bytes).serialize(serializer)
}

fn raw_or_none<S: Serializer>(bytes: &Option<&[u8]>, serializer: S) -> Result<S::Ok, S::Error> {
    bytes.map(Raw).serialize(serializer)
}

impl<'a> NodeChange<'a> {
    /// What `write` makes of the node, which is `before` until then.
    ///
    /// `before` must still be what memory has when the change is applied. So the caller holds
    /// the lock of the workflow ID from here until then.
    ///
    /// # Errors
    ///
    /// If data has 4 GiB or more.
    pub fn new(write: &'a NodeWrite, before: Option<&ChasmNode>) -> Result<Self, RecordError> {
        let data = write.node.data.as_deref();
        let had = before.and_then(|node| node.data.as_deref()).unwrap_or(&[]);
        let keep = data.map_or(0, |data| shared_prefix(had, data));
        Ok(Self {
            path: &write.encoded_path,
            metadata: Cow::Borrowed(&write.node.metadata),
            was: before.map(|_| length(had.len())).transpose()?,
            keep: length(keep)?,
            rest: data.map(|data| &data[keep..]),
        })
    }

    /// All of a node, as if there had been none.
    #[must_use]
    pub fn whole(path: &'a [u8], node: &'a ChasmNode) -> Self {
        Self {
            path,
            metadata: Cow::Borrowed(&node.metadata),
            was: None,
            keep: 0,
            rest: node.data.as_deref(),
        }
    }

    /// How many bytes of data the node had.
    pub(crate) fn bytes_before(&self) -> usize {
        self.was.unwrap_or(0) as usize
    }

    /// How many it has now.
    pub(crate) fn bytes_after(&self) -> usize {
        let has = |rest: &[u8]| self.keep as usize + rest.len();
        self.rest.map_or(0, has)
    }

    /// Make the node in `nodes` what this change says.
    ///
    /// # Errors
    ///
    /// If the node isn't what it was when the change was made. Then the log and the runs in
    /// memory have parted, and nothing that follows can be trusted. This node stays as it was.
    pub fn apply(self, nodes: &mut Nodes) -> Result<(), RecordError> {
        let found = nodes
            .get(self.path)
            .map(|node| node.data.as_ref().map_or(0, Vec::len));
        if found != self.was.map(|bytes| bytes as usize) || self.keep > self.was.unwrap_or(0) {
            return Err(RecordError::OtherNode {
                path: self.path.to_vec(),
                keep: self.keep,
                was: self.was,
                found,
            });
        }
        let metadata = self.metadata.into_owned();
        let Some(node) = nodes.get_mut(self.path) else {
            let data = self.rest.map(<[u8]>::to_vec);
            nodes.insert(self.path.to_vec(), ChasmNode { metadata, data });
            return Ok(());
        };
        node.metadata = metadata;
        let Some(rest) = self.rest else {
            node.data = None;
            return Ok(());
        };
        let data = node.data.get_or_insert_default();
        data.truncate(self.keep as usize);
        // Room for this much and no more. There are a great many runs, and one that waits for
        // hours would keep what `Vec` adds for the next time.
        data.reserve_exact(rest.len());
        data.extend_from_slice(rest);
        // Nor does it keep what it had before it shrank. A little is left alone, so that a node
        // that goes up and down isn't copied each time.
        if data.capacity() > 2 * data.len() {
            data.shrink_to_fit();
        }
        Ok(())
    }
}

/// What a record says of a run's root.
fn root_of<'a>(nodes: &'a [NodeChange<'_>]) -> Option<&'a NodeMetadata> {
    let root = nodes.iter().find(|node| node.path == ROOT)?;
    Some(&root.metadata)
}

impl Change<'_> {
    /// As [`Record::adds`].
    fn adds(&self) -> (i64, i64) {
        if let Some(bytes) = self.closes {
            return (-1, -signed(bytes));
        }
        // It has ended with an earlier change, which has taken all of it away.
        if root_of(&self.nodes).is_some_and(has_ended) {
            return (0, 0);
        }
        let more = |node: &NodeChange<'_>| signed(node.bytes_after()) - signed(node.bytes_before());
        (0, self.nodes.iter().map(more).sum())
    }
}

impl Create<'_> {
    /// As [`Record::adds`].
    fn adds(&self) -> (i64, i64) {
        if root_of(&self.nodes).is_some_and(has_ended) {
            return (0, 0);
        }
        let bytes = self.nodes.iter().map(|node| signed(node.bytes_after()));
        (1, bytes.sum())
    }
}

/// Bytes of data as a difference has them.
fn signed(bytes: impl TryInto<i64>) -> i64 {
    // No run comes near this. The growth limits are far below it.
    bytes.try_into().unwrap_or(i64::MAX)
}

/// How many bytes `a` and `b` have in common at their beginnings. It goes in steps first,
/// because a long history is hundreds of kilobytes, and those compare as fast as memory is read.
fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    const STEP: usize = 64;
    let (a_steps, _) = a.as_chunks::<STEP>();
    let (b_steps, _) = b.as_chunks::<STEP>();
    let steps = a_steps.iter().zip(b_steps);
    let at = steps.take_while(|(a, b)| a == b).count() * STEP;
    let rest = a[at..].iter().zip(&b[at..]);
    at + rest.take_while(|(a, b)| a == b).count()
}

fn length(bytes: usize) -> Result<u32, RecordError> {
    u32::try_from(bytes).map_err(|_| RecordError::TooLarge(bytes))
}

/// The log of the runs of a workflow ID, which is the log of its whole chain and of what
/// belongs to its runs.
///
/// The hash is the one by which v1.32.0 spreads workflow IDs over its shards
/// (`WorkflowIDToHistoryShard`, `common/util.go @ v1.32.0`), so IDs that differ only in a
/// number at their end spread well.
#[must_use]
pub fn log_for(namespace_id: &str, workflow_id: &str) -> u8 {
    let id = [namespace_id.as_bytes(), b"_", workflow_id.as_bytes()].concat();
    let log = fingerprint32(&id) % u32::from(LOGS);
    u8::try_from(log).expect("a remainder is less than the number of logs")
}

/// Why a record can't be written or read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    /// A length doesn't fit into its four bytes. The growth limits are far below that.
    #[error("{0} bytes are too many for one record")]
    TooLarge(usize),
    /// The record can't be put into bytes.
    #[error("a record can't be written: {0}")]
    Unwritable(postcard::Error),
    /// The bytes are no record.
    #[error("a record can't be read: {0}")]
    Unreadable(postcard::Error),
    /// The bytes don't end where the record does.
    #[error("a record of {length} bytes has {extra} after its end")]
    Longer {
        /// What the frame has.
        length: usize,
        /// What of it is left.
        extra: usize,
    },
    /// A frame doesn't have the length that it says. In a log it would swallow the next one, or
    /// leave something behind that is no frame.
    #[error("a record says that it has {says} bytes, but it has {has}")]
    OtherLength {
        /// What it says.
        says: usize,
        /// What it has.
        has: usize,
    },
    /// A record says what a run became, and doesn't name its root.
    #[error("a record of run {} doesn't have the run's root", .0.0)]
    NoRoot(RunKey),
    /// A frame is too short to say its own form.
    #[error("a record has no form")]
    NoForm,
    /// A newer release wrote the record.
    #[error("a record has form {0}, and this release knows the forms up to {known}", known = FORM)]
    UnknownForm(u8),
    /// A change was made to a node that wasn't what memory has.
    #[error("the node at {path:?} keeps {keep} bytes of {was:?}, but here it has {found:?}")]
    OtherNode {
        /// The node's encoded path.
        path: Vec<u8>,
        /// [`NodeChange::keep`].
        keep: u32,
        /// [`NodeChange::was`].
        was: Option<u32>,
        /// The bytes of the node's data in memory. `None` if there is no such node.
        found: Option<usize>,
    },
    /// The row of a stored run names a part that the store doesn't have.
    #[error("the row of run {} names part {part} of version {version}, which isn't there", .run.0)]
    NoPart {
        /// The run.
        run: RunKey,
        /// The part's number.
        part: u16,
        /// The version that wrote it.
        version: u64,
    },
    /// A segment goes on with a frame that no segment before it began.
    #[error("segment {0} goes on with a record that has no beginning")]
    NoBeginning(u64),
    /// A claim is shorter than what each claim says.
    #[error("a claim has {0} bytes")]
    ShortClaim(usize),
}

/// A record as a log takes it. Only [`Record::frame`] makes one, so nobody can queue bytes that
/// a restart couldn't read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    bytes: Bytes,
    may_grow: usize,
    deletes: Option<RunKey>,
}

impl Frame {
    /// The run that is gone once the record is durable, if it is a [`Record::Deleted`].
    pub(crate) fn deletes(&self) -> Option<RunKey> {
        self.deletes
    }

    /// How many bytes longer the frame can get when the writer sets [`Create::last_run_row`]
    /// right. 0 if the record begins no run.
    pub(crate) fn may_grow(&self) -> usize {
        self.may_grow
    }
}

impl From<Frame> for Bytes {
    fn from(frame: Frame) -> Self {
        frame.bytes
    }
}

impl Deref for Frame {
    type Target = Bytes;

    fn deref(&self) -> &Bytes {
        &self.bytes
    }
}

impl Record<'_> {
    /// How many more runs run once this record is durable than before it, and how many more
    /// bytes of data they have.
    ///
    /// The record says so by itself. So whoever adds this up over a tail, onto what the log's
    /// row says of the time before it, is right although not one run is loaded.
    #[must_use]
    pub fn adds(&self) -> (i64, i64) {
        match self {
            Self::Change(change) => change.adds(),
            Self::Create(create) => create.adds(),
            Self::CloseAndStart { close, start } => {
                let (closed, started) = (close.adds(), start.adds());
                (closed.0 + started.0, closed.1 + started.1)
            }
            Self::Deleted { ran, .. } => ran.map_or((0, 0), |bytes| (-1, -signed(bytes))),
            // These change nothing about the run itself.
            Self::StoredPart { .. } | Self::Stored { .. } | Self::Whole(_) => (0, 0),
        }
    }

    /// The frame of this record.
    ///
    /// # Errors
    ///
    /// If it has 4 GiB or more, or if a change or a beginning of a run doesn't name the root.
    /// Nobody could say then whether the run runs.
    pub fn frame(&self) -> Result<Frame, RecordError> {
        let has_root = |run, nodes: &[NodeChange<'_>]| match root_of(nodes) {
            Some(_) => Ok(()),
            None => Err(RecordError::NoRoot(run)),
        };
        match self {
            Self::Change(change) => has_root(change.run, &change.nodes)?,
            Self::Create(create) => has_root(create.run, &create.nodes)?,
            Self::CloseAndStart { close, start } => {
                has_root(close.run, &close.nodes)?;
                has_root(start.run, &start.nodes)?;
            }
            Self::Whole(whole) => has_root(whole.run, &whole.nodes)?,
            Self::StoredPart { .. } | Self::Stored { .. } | Self::Deleted { .. } => {}
        }
        let mut frame = vec![0; LENGTH_BYTES];
        frame.push(FORM);
        let mut frame = postcard::to_extend(self, frame).map_err(RecordError::Unwritable)?;
        let follow = length(frame.len() - LENGTH_BYTES)?;
        frame[..LENGTH_BYTES].copy_from_slice(&follow.to_le_bytes());
        Ok(Frame {
            bytes: frame.into(),
            may_grow: match self {
                // The key of the run in `Create::last_run_row`, and how long that is.
                Self::Create(_) | Self::CloseAndStart { .. } => 17,
                _ => 0,
            },
            deletes: match self {
                Self::Deleted { run, .. } => Some(*run),
                _ => None,
            },
        })
    }
}

impl<'a> Record<'a> {
    /// The record of a whole frame. It borrows what the nodes hold from the frame.
    ///
    /// # Errors
    ///
    /// If the frame isn't one that this release or an earlier one wrote.
    pub fn read(frame: &'a [u8]) -> Result<Self, RecordError> {
        let has = frame.len();
        if let Some(says) = frame_length(frame).filter(|says| *says != has) {
            return Err(RecordError::OtherLength { says, has });
        }
        match frame.get(LENGTH_BYTES..) {
            Some([1, record @ ..]) => match postcard::take_from_bytes(record) {
                Ok((record, [])) => Ok(record),
                Ok((_, extra)) => Err(RecordError::Longer {
                    length: frame.len(),
                    extra: extra.len(),
                }),
                Err(error) => Err(RecordError::Unreadable(error)),
            },
            Some([form, ..]) => Err(RecordError::UnknownForm(*form)),
            _ => Err(RecordError::NoForm),
        }
    }
}

/// The segment with which a server says that a log is its own now. It is all of the segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    /// The server's name for this start.
    pub owner: Uuid,
    /// The newest form that it writes.
    pub format: u16,
    /// How many logs it uses.
    pub logs: u16,
}

impl Claim {
    const BYTES: usize = 20;

    /// The claim of `owner`, by this release.
    #[must_use]
    pub fn new(owner: Uuid) -> Self {
        Self {
            owner,
            format: FORMAT,
            logs: LOGS.into(),
        }
    }

    /// The body of its segment.
    #[must_use]
    pub fn body(self) -> [u8; Self::BYTES] {
        let mut body = [0; Self::BYTES];
        body[..16].copy_from_slice(self.owner.as_bytes());
        body[16..18].copy_from_slice(&self.format.to_le_bytes());
        body[18..].copy_from_slice(&self.logs.to_le_bytes());
        body
    }

    /// The claim in the body of a segment. A later release may have written more behind it.
    ///
    /// # Errors
    ///
    /// If the body is too short.
    pub fn read(body: &[u8]) -> Result<Self, RecordError> {
        let Some(([owner @ .., f0, f1, l0, l1], _)) = body.split_first_chunk::<{ Self::BYTES }>()
        else {
            return Err(RecordError::ShortClaim(body.len()));
        };
        Ok(Self {
            owner: Uuid::from_bytes(*owner),
            format: u16::from_le_bytes([*f0, *f1]),
            logs: u16::from_le_bytes([*l0, *l1]),
        })
    }
}

/// Lays frames out as the segments of one append.
#[derive(Debug)]
pub struct Layout {
    segments: Vec<Segment>,
    /// The number of the next segment.
    next: u64,
    /// The newest segment that begins with a frame. A log can begin there.
    start: u64,
    /// How many bytes are still to come, as far as the caller has said.
    expected: usize,
    /// Whether all frames are inside of another one, so that a log can't begin at any of them.
    inside: bool,
}

impl Layout {
    /// The segments from number `first` on, for about `bytes` bytes.
    #[must_use]
    pub fn new(first: u64, bytes: usize) -> Self {
        Self {
            segments: Vec::with_capacity(bytes.div_ceil(VALUE_BYTES)),
            next: first,
            start: first,
            expected: bytes,
            inside: false,
        }
    }

    /// The same for frames of which a log has all or none, whatever happens between two of the
    /// segments. `bytes` is exactly how many they have together. The segments get
    /// [`Self::SEVERAL_BYTES`] more.
    ///
    /// # Panics
    ///
    /// If they have 4 GiB or more.
    #[must_use]
    pub fn several(first: u64, bytes: usize) -> Self {
        let mut layout = Self::new(first, Self::SEVERAL_BYTES + bytes);
        let follow = length(1 + bytes).expect("an append is far smaller");
        layout.add(&follow.to_le_bytes(), Begins::Frame);
        layout.add(&[SEVERAL], Begins::Rest);
        layout.inside = true;
        layout
    }

    /// What it takes to put several frames into one.
    pub const SEVERAL_BYTES: usize = LENGTH_BYTES + 1;

    /// Add a frame, or as much of a very large one as goes into this append. Gives the number
    /// from which a log has to be kept so that it still has the frame. A log can't begin in the
    /// middle of a frame, so that can be a segment before the one that the frame begins in.
    pub fn frame(&mut self, frame: &[u8]) -> u64 {
        if self.inside {
            self.rest(frame);
            return self.start;
        }
        if self.room() == 0 {
            self.start = self.next;
        }
        self.add(frame, Begins::Frame);
        self.start
    }

    /// Go on with a frame that an append before this one began.
    pub fn rest(&mut self, rest: &[u8]) {
        self.add(rest, Begins::Rest);
    }

    /// What is laid out so far.
    #[must_use]
    pub fn segments(self) -> Vec<Segment> {
        self.segments
    }

    /// How much more goes into the last segment.
    fn room(&self) -> usize {
        self.segments
            .last()
            .map_or(0, |segment| VALUE_BYTES - segment.body.len())
    }

    fn add(&mut self, mut bytes: &[u8], mut begins: Begins) {
        while !bytes.is_empty() {
            if self.room() == 0 {
                self.segments.push(Segment {
                    number: self.next,
                    begins,
                    body: Vec::with_capacity(self.expected.min(VALUE_BYTES)),
                });
                self.next += 1;
            }
            let (now, later) = bytes.split_at(self.room().min(bytes.len()));
            let segment = self.segments.last_mut().expect("there is one with room");
            segment.body.extend_from_slice(now);
            self.expected = self.expected.saturating_sub(now.len());
            bytes = later;
            begins = Begins::Rest;
        }
    }
}

/// A frame that a log has, and from which segment on the log has to be kept so that it still
/// has it.
pub type Framed = (u64, Bytes);

/// Finds the frames of a log in its segments, which are given to it one by one and in order.
///
/// The frames are pieces of the segments and copy nothing. Only a frame that runs over the end
/// of a segment is put together in a place of its own.
#[derive(Debug, Default)]
pub struct FrameReader {
    /// What is there so far of a frame that hasn't ended.
    begun: BytesMut,
    /// The newest segment that began with a frame.
    start: u64,
    /// The same as of the beginning of the frame in `begun`.
    begun_start: u64,
}

impl FrameReader {
    /// The frames that end in `segment`, in order.
    ///
    /// If a frame was still to go on and the segment is a claim or begins with a frame, the
    /// rest was never written. Then nothing of that change counts, and what is there of it is
    /// dropped. Until such a segment comes, a frame without its end is one that isn't read to
    /// the end yet.
    ///
    /// # Errors
    ///
    /// If the segment goes on with a frame that has no beginning, or if a frame of several
    /// others has something else in it. No server writes that.
    pub fn read(&mut self, segment: Segment) -> Result<Vec<Framed>, RecordError> {
        let mut body = Bytes::from(segment.body);
        let mut frames = Vec::new();
        match segment.begins {
            Begins::Claim => {
                self.begun.clear();
                return Ok(frames);
            }
            Begins::Frame => {
                self.begun.clear();
                self.start = segment.number;
            }
            Begins::Rest if self.begun.is_empty() => {
                return Err(RecordError::NoBeginning(segment.number));
            }
            Begins::Rest => match self.go_on(&mut body) {
                Some(frame) => unpack(self.begun_start, frame, &mut frames)?,
                None => return Ok(frames),
            },
        }
        while let Some(frame) = split_frame(&mut body) {
            unpack(self.start, frame, &mut frames)?;
        }
        if !body.is_empty() {
            self.begun.extend_from_slice(&body);
            self.begun_start = self.start;
        }
        Ok(frames)
    }

    /// How many bytes there are of a frame that hasn't ended.
    #[must_use]
    pub fn begun(&self) -> usize {
        self.begun.len()
    }

    /// Take what `body` has of the frame that was begun. Gives the frame if that is its end.
    fn go_on(&mut self, body: &mut Bytes) -> Option<Bytes> {
        // The cut can be inside of the length itself.
        let missing = LENGTH_BYTES.saturating_sub(self.begun.len());
        self.begun
            .extend_from_slice(&body.split_to(missing.min(body.len())));
        let missing = frame_length(&self.begun)?.saturating_sub(self.begun.len());
        let last = missing <= body.len();
        self.begun
            .extend_from_slice(&body.split_to(missing.min(body.len())));
        last.then(|| self.begun.split().freeze())
    }
}

/// Add a whole frame to `frames`, or those that it holds.
fn unpack(start: u64, mut frame: Bytes, frames: &mut Vec<Framed>) -> Result<(), RecordError> {
    if frame.get(LENGTH_BYTES) != Some(&SEVERAL) {
        frames.push((start, frame));
        return Ok(());
    }
    let mut inside = frame.split_off(Layout::SEVERAL_BYTES);
    while let Some(frame) = split_frame(&mut inside) {
        frames.push((start, frame));
    }
    if inside.is_empty() {
        return Ok(());
    }
    Err(RecordError::OtherLength {
        says: frame_length(&inside).unwrap_or(LENGTH_BYTES),
        has: inside.len(),
    })
}

/// Take the frame at the beginning of `bytes`, if all of it is there.
fn split_frame(bytes: &mut Bytes) -> Option<Bytes> {
    let length = frame_length(bytes).filter(|length| *length <= bytes.len())?;
    Some(bytes.split_to(length))
}

/// How long the frame at the beginning of `bytes` is, its length included, if they say so.
fn frame_length(bytes: &[u8]) -> Option<usize> {
    let (length, _) = bytes.split_first_chunk::<LENGTH_BYTES>()?;
    Some(LENGTH_BYTES + u32::from_le_bytes(*length) as usize)
}
