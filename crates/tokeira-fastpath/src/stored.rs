//! A run as the store has it beside the log: one row, and parts if the row can't hold it.
//!
//! The row has the nodes of the run in the form in which a record has them ([`NodeChange`]). So
//! a run is put together by the same code however it comes back, and what a node is made of is
//! described in one place.
//!
//! | Bytes of the row | |
//! |---|---|
//! | 1 | the form, today 1 |
//! | the rest | `Row`, as `postcard` writes it |
//!
//! Nearly every run fits into its row. Such a run is stored once, when it has finished.
//!
//! # Parts
//!
//! A row can have [`VALUE_BYTES`]. If a run needs more, the data of its root goes into parts, as
//! it is and in pieces of that size. The row then has everything else: the list of the parts and
//! the nodes without that data. If even this is too much, the nodes go into further parts after
//! those of the data, and only the list is left.
//!
//! **A new copy leaves alone what hasn't changed.** The root's data begins with the history,
//! which only grows. Memory knows how many bytes at its beginning are the same as in the copy
//! before (`Resident::unchanged`), and each part that lies within them is used again. The log
//! has told memory that number with each change, so nothing here has to know what the data means,
//! and a run whose history were ever written anew would simply have all its parts written anew.
//!
//! The parts have no form of their own. The row that names them says it for them, and their size
//! belongs to it. So a release that cuts them in another way writes another form, and doesn't use
//! the parts of an older copy.
//!
//! # The row of a workflow ID
//!
//! With the copy of an ID's last run goes what a start decides by ([`LastRunBody`]).
//!
//! The recorded files in `testdata/` hold one of each. They are never changed, and a new form
//! gets files of its own.

use std::{borrow::Cow, iter};

use prost::Message as _;
use serde::{Deserialize, Serialize};
use time::{Date, OffsetDateTime, Time};
use tokeira_chasm::{ChasmNode, EngineComponent as _, ExecutionKey, ScheduledTask, Task as _};
use tokeira_kernel::{
    EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, WorkflowState,
};
use tokeira_storage::fast_path::{Place, StoredRunRow, VALUE_BYTES};
use uuid::Uuid;

use crate::{
    record::{FORM, NodeChange, Nodes, ROOT, RecordError, StoredCopy},
    residents::{Resident, Stage},
    workflow::{
        ActivityDispatch, WorkflowData, WorkflowRun, WorkflowTaskDispatch, activity_dispatch_type,
        at, workflow_archetype, workflow_task_dispatch_type,
    },
};

#[cfg(test)]
mod tests;

/// The most bytes of request IDs that the row of a workflow ID repeats.
const REQUEST_BYTES: usize = 64 * 1024;

/// What the row of a run has.
#[derive(Debug, Serialize, Deserialize)]
struct Row<'a> {
    /// Whose run it is.
    key: Cow<'a, ExecutionKey>,
    /// As in [`StoredCopy::parts`].
    parts: Vec<u64>,
    /// How many of them, from the last one back, have the nodes in place of `nodes`.
    with_nodes: u16,
    /// All nodes. If the run has parts, the root's data goes on after what those have of it.
    #[serde(borrow)]
    nodes: Vec<NodeChange<'a>>,
}

/// A copy of a run as of its last durable change, on its way into the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    /// What the row has.
    pub body: Vec<u8>,
    /// The parts that no copy before this one has written, each with its number.
    pub new_parts: Vec<(u16, Vec<u8>)>,
    /// For each part the version that wrote it.
    pub all_parts: Vec<u64>,
}

impl Stored {
    /// The copy of `resident`. `None` if memory doesn't have the run as a whole.
    ///
    /// This writes the run's bytes once and nothing else. For a small run that is a few
    /// microseconds, and for the largest one some milliseconds.
    #[must_use]
    pub fn of(resident: &Resident) -> Option<Self> {
        let key = resident.key()?;
        let row = |parts: &[u64], with_nodes, nodes| {
            let row = Row {
                key: Cow::Borrowed(key),
                parts: parts.to_vec(),
                with_nodes,
                nodes,
            };
            write(&row, vec![FORM])
        };
        let nodes = || {
            let nodes = resident.nodes().iter();
            nodes.map(|(path, node)| NodeChange::whole(path, node))
        };
        if resident.data_bytes() <= VALUE_BYTES {
            let body = row(&[], 0, nodes().collect());
            if body.len() <= VALUE_BYTES {
                return Some(Self {
                    body,
                    new_parts: Vec::new(),
                    all_parts: Vec::new(),
                });
            }
        }

        let version = resident.version();
        let data = resident.nodes().get(ROOT)?.data.as_deref();
        let mut pieces: Vec<&[u8]> = data.unwrap_or_default().chunks(VALUE_BYTES).collect();
        let had = u32::try_from(data.map_or(0, <[u8]>::len));
        let had = had.expect("the growth limits are far below 4 GiB");
        let mut without_data: Vec<_> = nodes().collect();
        for root in without_data.iter_mut().filter(|node| node.path == ROOT) {
            if had > 0 {
                root.was = Some(had);
                root.keep = had;
                root.rest = Some(&[]);
            }
        }
        // Of a copy that has all of this already, every part is used again.
        let same = resident.unchanged() / VALUE_BYTES;
        let last = resident.copy().map_or(&[][..], |copy| &copy.parts);
        let used_again = &last[..same.min(last.len())];
        let versions = |parts: usize| -> Vec<u64> {
            let new = iter::repeat(version);
            let used_again = used_again.iter().copied();
            used_again.chain(new).take(parts).collect()
        };

        let mut all_parts = versions(pieces.len());
        let nodes = write(&without_data, Vec::new());
        let mut body = row(&all_parts, 0, without_data);
        if body.len() > VALUE_BYTES {
            let of_nodes = nodes.chunks(VALUE_BYTES);
            let with_nodes = number(of_nodes.len());
            pieces.extend(of_nodes);
            all_parts = versions(pieces.len());
            body = row(&all_parts, with_nodes, Vec::new());
        }
        let new_parts = pieces.into_iter().enumerate().skip(used_again.len());
        let new_parts = new_parts.map(|(part, body)| (number(part), body.to_vec()));
        Some(Self {
            body,
            new_parts: new_parts.collect(),
            all_parts,
        })
    }
}

/// The run of `row`: whose it is, its copy as memory notes it, and its nodes.
///
/// # Errors
///
/// If this release can't read it, or if something of it isn't there. The caller sets the run
/// aside and goes on with the others.
pub fn read(row: &StoredRunRow) -> Result<(ExecutionKey, StoredCopy, Nodes), RecordError> {
    let Row {
        key,
        parts,
        with_nodes,
        nodes,
    } = from_form(&row.body)?;
    // The store can also have parts of a later copy that was never completed.
    let find = |(part, version): (u16, &u64)| {
        let mut all = row.parts.iter();
        let found = all.find(|it| (it.part, it.version) == (part, *version));
        let found = found.ok_or(RecordError::NoPart {
            run: row.run,
            part,
            version: *version,
        });
        found.map(|part| part.body.as_slice())
    };
    let found: Vec<&[u8]> = (0..).zip(&parts).map(find).collect::<Result<_, _>>()?;
    let of_data = found.len().saturating_sub(with_nodes.into());
    let (data, of_nodes) = found.split_at(of_data);
    let joined = of_nodes.concat();
    let nodes = match of_nodes {
        [] => nodes,
        _ => read_all(&joined)?,
    };

    let mut run = Nodes::new();
    if !data.is_empty()
        && let Some(root) = nodes.iter().find(|node| node.path == ROOT)
    {
        // What the root's data goes on from.
        let begun = ChasmNode {
            metadata: root.metadata.clone().into_owned(),
            data: Some(data.concat()),
        };
        run.insert(ROOT.to_vec(), begun);
    }
    for node in nodes {
        node.apply(&mut run)?;
    }
    if !run.contains_key(ROOT) {
        return Err(RecordError::NoRoot(row.run));
    }
    let copy = StoredCopy {
        version: row.version,
        finished: matches!(row.place, Place::Finished { .. }),
        parts,
    };
    Ok((key.into_owned(), copy, run))
}

/// What the row of a workflow ID says of the ID's last run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRunBody {
    /// Whose run it is. A start compares the workflow ID, because two of them can have one hash.
    pub key: ExecutionKey,
    /// What a start decides by. `None` if only the run itself says it. So it is for everything
    /// that isn't a workflow's run, and that no client starts.
    pub decides: Option<Decides>,
}

/// What v1.32.0 compares when a workflow is started whose ID has had a run
/// (`startworkflow/api.go @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decides {
    /// The run's status, by its number in the store.
    pub status: i16,
    /// The first run of its chain.
    pub first_run: Uuid,
    /// The request that began it.
    pub started_by: String,
    /// The other requests that it has from starts and updates, each with whether it counts as
    /// one that began it. `None` if they take more than 64 KiB. Then the run has to be read.
    pub requests: Option<Vec<(String, bool)>>,
    /// Whether it has taken calls of other runs that may come again. Then the run has to be read
    /// as well, because the next one gets the notes of them.
    pub has_taken: bool,
}

/// What the rows of a copy say beside the run itself. All of it comes from one look at its data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts {
    /// What the row of its workflow ID says, if it is the ID's last run.
    pub last_run: LastRunBody,
    /// When it needs something next, if it still runs. For a run that has finished it is when the
    /// store may let go of it. The year 9999 stands for never.
    pub at: OffsetDateTime,
}

impl Facts {
    /// Those of `resident`. `None` if memory doesn't have the run as a whole.
    #[must_use]
    pub fn of(resident: &Resident) -> Option<Self> {
        let key = resident.key()?.clone();
        let root = resident.nodes().get(ROOT)?;
        let is_workflow = resident.archetype() == Some(workflow_archetype());
        let data = root.data.as_deref().filter(|_| is_workflow);
        // If it can't be read, a start or the next owner reads the run itself, and says so.
        let data = data.and_then(|data| WorkflowData::decode(data).ok());
        let delete_at = data.as_ref().map_or(0, |data| data.delete_at);
        let has_taken = data.as_ref().is_some_and(|data| !data.taken.is_empty());
        let run = data.map(WorkflowRun::from_data);
        let state = run.as_ref().and_then(|run| run.state().ok()?);
        let at = match resident.stage() {
            Stage::Running => due_at(root, state),
            // A delivery of callbacks goes with the workflow that it belongs to.
            _ if delete_at == 0 => never(),
            _ => at(delete_at),
        };
        let decides = run.as_ref().zip(state);
        let decides = decides.and_then(|(run, state)| decides_by(run, state, has_taken));
        Some(Self {
            last_run: LastRunBody { key, decides },
            at,
        })
    }
}

/// When a run that goes on needs something next. A task that waits for a worker counts from when
/// it was added, which is what its place in the queue goes by.
fn due_at(root: &ChasmNode, state: Option<&WorkflowState>) -> OffsetDateTime {
    let outbox = &root.metadata.outbox;
    let tasks = outbox.side_effect_tasks.iter();
    let waiting = tasks.filter_map(|task| waits_since(task, state)).min();
    let timer = || outbox.earliest_pure_deadline().map(at);
    waiting.or_else(timer).unwrap_or_else(never)
}

/// `None` if nobody waits for `task` any more.
fn waits_since(task: &ScheduledTask, state: Option<&WorkflowState>) -> Option<OffsetDateTime> {
    let (kind, payload) = (task.task_type_id, &task.payload);
    match state {
        Some(state) if kind == workflow_task_dispatch_type() => {
            let task = WorkflowTaskDispatch::decode(payload).ok()?;
            task.waits_since(state)
        }
        Some(state) if kind == activity_dispatch_type() => {
            let task = ActivityDispatch::decode(payload).ok()?;
            task.waits_since(state)
        }
        // It is something for another run or somebody outside, and overdue if it isn't done.
        _ => Some(OffsetDateTime::UNIX_EPOCH),
    }
}

/// The time that stands for never.
fn never() -> OffsetDateTime {
    let day = Date::from_ordinal_date(9999, 1).expect("that year has a first day");
    OffsetDateTime::new_utc(day, Time::MIDNIGHT)
}

impl LastRunBody {
    /// The bytes of the row.
    #[must_use]
    pub fn bytes(&self) -> Vec<u8> {
        write(self, vec![FORM])
    }

    /// What the bytes of a row say.
    ///
    /// # Errors
    ///
    /// If this release can't read them.
    pub fn read(bytes: &[u8]) -> Result<Self, RecordError> {
        from_form(bytes)
    }
}

/// What a start decides by if `run`, which is in `state`, is the last one of its ID.
fn decides_by(run: &WorkflowRun, state: &WorkflowState, has_taken: bool) -> Option<Decides> {
    // A signal's request says nothing about a start, so `recorded_request` passes it over.
    let requests = state
        .request_id_infos
        .iter()
        .filter(|(_, info)| info.event_type != EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
        .map(|(id, info)| {
            let began = info.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_STARTED;
            (id, began)
        });
    let bytes: usize = requests.clone().map(|(id, _)| id.len()).sum();
    let requests = requests.map(|(id, began)| (id.clone(), began));
    Some(Decides {
        status: state.status.to_db_smallint(),
        first_run: state.first_run().0,
        started_by: run.start_request_id().ok()?.to_owned(),
        requests: (bytes <= REQUEST_BYTES).then(|| requests.collect()),
        has_taken,
    })
}

fn write(what: &impl Serialize, begun: Vec<u8>) -> Vec<u8> {
    postcard::to_extend(what, begun).expect("everything here can be put into bytes")
}

/// The number of a part. A run has some sixty of them at most.
fn number(part: usize) -> u16 {
    u16::try_from(part).expect("the growth limits allow far fewer parts")
}

fn from_form<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, RecordError> {
    match bytes {
        [1, rest @ ..] => read_all(rest),
        [form, ..] => Err(RecordError::UnknownForm(*form)),
        [] => Err(RecordError::NoForm),
    }
}

fn read_all<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, RecordError> {
    match postcard::take_from_bytes(bytes) {
        Ok((read, [])) => Ok(read),
        Ok((_, extra)) => Err(RecordError::Longer {
            length: bytes.len(),
            extra: extra.len(),
        }),
        Err(error) => Err(RecordError::Unreadable(error)),
    }
}
