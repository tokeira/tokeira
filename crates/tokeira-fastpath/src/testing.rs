//! A small state for tests, in place of the workflows. The tests of those have [`workflows`].
//!
//! [`World`] makes changes of runs and remembers for each frame what the runs are once the log
//! has it. So a test can say from the log's bytes alone what memory should have, without the
//! code that it tests.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fmt, future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use tokeira_chasm::{
    ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, ScheduledTask, TaskId, TaskKind,
    VersionedTransition,
};
use tokeira_storage::{
    ExpectedVersion, NodeWrite,
    fast_path::{
        Append, AppendError, Begins, Call, DeleteRun, FastPathStore, Fault, Faults,
        InMemoryFastPathStore, LOGS, Place, RunPart, RunTable, Segment, Step as At, StoreRun,
        StoredRunRow, Trim,
    },
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::{
    task::yield_now,
    time::{advance, sleep},
};
use tracing::{Subscriber, field::Field, span};
use uuid::Uuid;

use crate::{
    nodes::place,
    record::{
        Change, Claim, Create, Frame, FrameReader, NodeChange, Nodes, Record, StoredCopy, Whole,
    },
    residents::{Residents, Table},
    serving::Logs,
    stored,
    workflow::workflow_archetype,
    writer::{CopySource, Room, RunCopy},
};

pub(crate) mod truth;
pub(crate) mod workflows;
pub(crate) mod workload;

/// The namespace of all runs here.
pub(crate) const NAMESPACE: &str = "0b5a3f0e-6a0c-4f43-9a57-6d0f3d0c1a11";
/// Their kind.
pub(crate) const ARCHETYPE: u32 = 7;

/// How many bytes and segments a keeper leaves in a tail.
pub(crate) type TailBound = (u64, u64);
/// A tail with room for everything that a test does, so nothing is stored beside the log.
pub(crate) const LONG: TailBound = (16 * 1024 * 1024, 4_096);
/// A tail with room for nothing. Each change is followed by a copy of its run, and the log loses
/// what it has of it.
pub(crate) const SHORT: TailBound = (0, 0);
/// It makes no difference where a server finds the runs.
pub(crate) const TAILS: [TailBound; 2] = [LONG, SHORT];

/// The memory of a server with such a tail. If the log keeps nothing that a copy can have, memory
/// keeps no run that it can do without.
pub(crate) fn residents_beside(tail: TailBound) -> Residents {
    match tail {
        SHORT => Residents::with_bound(0),
        _ => Residents::default(),
    }
}

/// Say of each run in the memory of `logs` that its visibility record is written, and let those go
/// that memory can do without then. Nobody writes these records yet.
pub(crate) async fn visibility_is_written(logs: &Logs) {
    for log in 0..LOGS {
        {
            let mut table = logs.residents().table(log);
            let owing = table.runs().filter(|(_, run)| run.owes_visibility());
            let owing: Vec<RunKey> = owing.map(|(run, _)| run).collect();
            for run in owing {
                table.visibility_written(run);
            }
        }
        logs.residents().let_go(log).await;
    }
}

/// [`NAMESPACE`] as the store has it.
pub(crate) fn namespace() -> NamespaceId {
    NamespaceId(NAMESPACE.parse().unwrap())
}

/// A run as of one of its changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct State {
    pub(crate) version: u64,
    pub(crate) nodes: Nodes,
}

/// What a change does to a run.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Step {
    /// How many bytes its history gains, about.
    pub(crate) bytes: usize,
    /// Whether it closes the run.
    pub(crate) closes: bool,
}

/// What a run is once a frame is in the log. `None` for one that is gone.
type Effect = (RunKey, Option<State>);

/// Everything that a test has made.
#[derive(Debug)]
pub(crate) struct World {
    /// By the frame, without what it says of stored rows. The writer can set that right. They are
    /// in order because a frame can be large, and then a hash takes long.
    effects: BTreeMap<Bytes, Vec<Effect>>,
    keys: BTreeMap<RunKey, ExecutionKey>,
    /// Counts what was made, so that no two frames are the same.
    made: u32,
    /// Of what kind its runs are.
    pub(crate) archetype: u32,
    /// Whether a run that has ended has left something to do.
    pub(crate) owes: bool,
}

impl Default for World {
    fn default() -> Self {
        Self {
            effects: BTreeMap::new(),
            keys: BTreeMap::new(),
            made: 0,
            archetype: ARCHETYPE,
            owes: true,
        }
    }
}

impl World {
    /// One whose runs are workflows as far as the log and the store can tell. Nobody can read
    /// their data. `owes` says whether one that has ended has left something to do.
    pub(crate) fn of_workflows(owes: bool) -> Self {
        Self {
            archetype: workflow_archetype(),
            owes,
            ..Self::default()
        }
    }

    pub(crate) fn key(&self, run: RunKey) -> &ExecutionKey {
        &self.keys[&run]
    }

    pub(crate) fn create(
        &mut self,
        workflow_id: &str,
        step: Step,
        last_run_row: Option<RunKey>,
    ) -> (RunKey, Frame) {
        let (run, writes) = self.begin(workflow_id, step);
        let frame = Record::Create(first(run, &self.keys[&run], &writes, last_run_row));
        let frame = frame.frame().unwrap();
        self.remember(&frame, vec![(run, Some(state(1, None, writes)))]);
        (run, frame)
    }

    pub(crate) fn change(&mut self, run: RunKey, before: &State, step: Step) -> Frame {
        let writes = self.write(Some(before), step);
        self.changed(run, before, writes)
    }

    /// A change after which the root has the data `root`, and the second node `child`.
    pub(crate) fn change_to(
        &mut self,
        run: RunKey,
        before: &State,
        root: Vec<u8>,
        child: Option<Vec<u8>>,
    ) -> Frame {
        self.made += 1;
        let made = self.made;
        let runs = Some(LifecycleState::Running);
        let mut writes = vec![node_write(b"", metadata(made, runs), Some(root))];
        writes.extend(child.map(|data| node_write(b"child", metadata(made, None), Some(data))));
        self.changed(run, before, writes)
    }

    fn changed(&mut self, run: RunKey, before: &State, writes: Vec<NodeWrite>) -> Frame {
        let frame = Record::Change(change(run, before, &writes))
            .frame()
            .unwrap();
        let after = state(before.version + 1, Some(before), writes);
        self.remember(&frame, vec![(run, Some(after))]);
        frame
    }

    pub(crate) fn close_and_start(
        &mut self,
        run: RunKey,
        before: &State,
        last_run_row: Option<RunKey>,
    ) -> (RunKey, Frame) {
        let step = |closes| Step { bytes: 40, closes };
        let close = self.write(Some(before), step(true));
        let workflow_id = self.keys[&run].business_id.clone();
        let (next, start) = self.begin(&workflow_id, step(false));
        let frame = Record::CloseAndStart {
            close: change(run, before, &close),
            start: first(next, &self.keys[&next], &start, last_run_row),
        };
        let frame = frame.frame().unwrap();
        let closed = state(before.version + 1, Some(before), close);
        let started = state(1, None, start);
        self.remember(&frame, vec![(run, Some(closed)), (next, Some(started))]);
        (next, frame)
    }

    /// All of a run, which is known to be the last of its workflow ID if `last_run_row` says
    /// which run the ID's row names.
    pub(crate) fn whole(
        &self,
        run: RunKey,
        now: &State,
        last_run_row: Option<Option<RunKey>>,
        copy: Option<StoredCopy>,
        loose_parts: &[(u64, u16)],
    ) -> Frame {
        let nodes = now.nodes.iter();
        let record = Record::Whole(Whole {
            run,
            key: Cow::Borrowed(&self.keys[&run]),
            version: now.version,
            last_run_row,
            copy,
            loose_parts: loose_parts.to_vec(),
            nodes: nodes
                .map(|(path, node)| NodeChange::whole(path, node))
                .collect(),
        });
        record.frame().unwrap()
    }

    /// The end of what there is of a run. `now` is the run if it can still run. If it does, it
    /// stands for callback deliveries here, and otherwise for a workflow.
    pub(crate) fn deleted(&mut self, run: RunKey, now: Option<&State>) -> Frame {
        let ran = now.and_then(ran);
        let record = Record::Deleted {
            run,
            ran,
            visibility_in: ran.is_none().then(namespace),
        };
        let frame = record.frame().unwrap();
        self.effects.insert(Bytes::clone(&frame), vec![(run, None)]);
        frame
    }

    /// What the runs are if a log holds these frames, in this order.
    pub(crate) fn after(
        &self,
        frames: impl IntoIterator<Item = impl Into<Bytes>>,
    ) -> BTreeMap<RunKey, State> {
        // A run can be large, so only what is left in the end is copied.
        let mut runs = BTreeMap::<RunKey, Cow<'_, State>>::new();
        for frame in frames.into_iter().map(Into::into) {
            if let Record::Whole(whole) = Record::read(&frame).unwrap() {
                let state = State {
                    version: whole.version,
                    nodes: nodes_of(whole.nodes),
                };
                let before = runs.get(&whole.run);
                let before = before.expect("nobody writes a run again that is gone");
                assert!(**before == state, "it is what the run was");
                continue;
            }
            for (run, state) in self.effects.get(&bare(&frame)).into_iter().flatten() {
                match state {
                    Some(state) => runs.insert(*run, Cow::Borrowed(state)),
                    None => runs.remove(run),
                };
            }
        }
        let runs = runs.into_iter();
        runs.map(|(run, state)| (run, state.into_owned())).collect()
    }

    /// The last run of each workflow ID if a log holds these frames, in this order. An ID isn't in
    /// there if it has never had a run or its last one is deleted.
    pub(crate) fn last_runs(&self, frames: &[Bytes]) -> BTreeMap<&str, RunKey> {
        let mut last_runs = BTreeMap::new();
        for frame in frames {
            let begins = match Record::read(frame).unwrap() {
                Record::Create(start) | Record::CloseAndStart { start, .. } => start.run,
                Record::Deleted { run, .. } => {
                    let id = self.keys[&run].business_id.as_str();
                    // If a later run has the ID, that one keeps it.
                    if last_runs.get(id) == Some(&run) {
                        last_runs.remove(id);
                    }
                    continue;
                }
                _ => continue,
            };
            last_runs.insert(self.keys[&begins].business_id.as_str(), begins);
        }
        last_runs
    }

    /// Which run the row of each workflow ID names if a log holds these frames, in this order. An ID
    /// without a row isn't in there. This goes by what happened to the runs, and not by what the
    /// frames say of rows.
    pub(crate) fn last_run_rows(&self, frames: &[Bytes]) -> BTreeMap<&str, RunKey> {
        let (mut last_runs, mut rows) = (BTreeMap::new(), BTreeMap::new());
        for frame in frames {
            match Record::read(frame).unwrap() {
                Record::Create(start) | Record::CloseAndStart { start, .. } => {
                    let id = self.keys[&start.run].business_id.as_str();
                    last_runs.insert(id, start.run);
                }
                // A copy of the last run brings the row with it. One of an earlier run doesn't.
                Record::Stored { run, .. } => {
                    let id = self.keys[&run].business_id.as_str();
                    if last_runs.get(id) == Some(&run) {
                        rows.insert(id, run);
                    }
                }
                Record::Deleted { run, .. } => {
                    let id = self.keys[&run].business_id.as_str();
                    let was_the_last = last_runs.get(id) == Some(&run);
                    // Whichever the row names, the ID has no run any more. Otherwise a later start
                    // would find an earlier run.
                    if was_the_last || rows.get(id) == Some(&run) {
                        rows.remove(id);
                    }
                    if was_the_last {
                        last_runs.remove(id);
                    }
                }
                _ => {}
            }
        }
        rows
    }

    fn remember(&mut self, frame: &Bytes, effects: Vec<Effect>) {
        let before = self.effects.insert(bare(frame), effects);
        assert!(before.is_none(), "no two changes are the same");
    }

    fn begin(&mut self, workflow_id: &str, step: Step) -> (RunKey, Vec<NodeWrite>) {
        self.made += 1;
        let id = Uuid::from_u128(u128::from(self.made));
        let key = ExecutionKey::new(NAMESPACE, workflow_id, id.to_string());
        // Whoever reads a run from the store sees whether it is the one that its key says.
        let (_, run) = place(&key).unwrap();
        self.keys.insert(run, key);
        (run, self.write(None, step))
    }

    /// The root's data is the history, which only grows, and then something that is different
    /// each time. A second node comes later, and has data now and then.
    fn write(&mut self, before: Option<&State>, step: Step) -> Vec<NodeWrite> {
        self.made += 1;
        let made = self.made;
        let data = |path: &[u8]| before.and_then(|state| state.nodes.get(path)?.data.clone());
        let mut history = data(b"").unwrap_or_default();
        let ends = history.iter().rposition(|byte| *byte == b'|');
        history.truncate(ends.unwrap_or(0));
        history.extend_from_slice(format!("event {made};").as_bytes());
        history.resize(history.len() + step.bytes, b'x');
        history.extend_from_slice(format!("|state {made}").as_bytes());

        let state = if step.closes {
            LifecycleState::Completed
        } else {
            LifecycleState::Running
        };
        let mut root = metadata(made, Some(state));
        root.component_type_id = self.archetype;
        if step.closes && !self.owes {
            root.outbox.side_effect_tasks.clear();
        }
        let mut writes = vec![node_write(b"", root, Some(history))];
        if made.is_multiple_of(3) {
            let data = made.is_multiple_of(2).then(|| made.to_le_bytes().to_vec());
            writes.push(node_write(b"child", metadata(made, None), data));
        }
        writes
    }
}

/// A frame without what it says of stored rows.
pub(crate) fn bare(frame: &Bytes) -> Bytes {
    let mut record = Record::read(frame).unwrap();
    let (Record::Create(start) | Record::CloseAndStart { start, .. }) = &mut record else {
        return frame.clone();
    };
    start.last_run_row = None;
    Bytes::clone(&record.frame().unwrap())
}

/// The nodes that a list with all of them says.
pub(crate) fn nodes_of(all: Vec<NodeChange<'_>>) -> Nodes {
    let nodes = all.into_iter().map(|node| {
        let (metadata, data) = (node.metadata.into_owned(), node.rest.map(<[u8]>::to_vec));
        (node.path.to_vec(), ChasmNode { metadata, data })
    });
    nodes.collect()
}

pub(crate) fn metadata(made: u32, state: Option<LifecycleState>) -> NodeMetadata {
    let at = VersionedTransition {
        namespace_failover_version: 0,
        transition_count: made.into(),
    };
    let mut metadata = NodeMetadata::new(ARCHETYPE, state, at);
    metadata.outbox.push(ScheduledTask {
        kind: TaskKind::SideEffect,
        task_type_id: 1,
        payload: made.to_le_bytes().to_vec(),
        fire_at_unix_nanos: None,
        id: TaskId {
            versioned_transition: at,
            offset: 0,
        },
    });
    metadata
}

fn node_write(path: &[u8], metadata: NodeMetadata, data: Option<Vec<u8>>) -> NodeWrite {
    NodeWrite {
        encoded_path: path.to_vec(),
        node: ChasmNode { metadata, data },
        expected: ExpectedVersion::Absent,
    }
}

fn change<'a>(run: RunKey, before: &State, writes: &'a [NodeWrite]) -> Change<'a> {
    let nodes = writes
        .iter()
        .map(|write| NodeChange::new(write, before.nodes.get(&write.encoded_path)).unwrap());
    let ends = writes.iter().any(|write| closed(&write.node));
    Change {
        run,
        version: before.version + 1,
        closes: ran(before).filter(|_| ends),
        nodes: nodes.collect(),
    }
}

/// How many bytes of data a run has if it still runs.
pub(crate) fn ran(state: &State) -> Option<u64> {
    let (runs, bytes) = running([state]);
    (runs == 1).then_some(bytes)
}

fn closed(node: &ChasmNode) -> bool {
    node.metadata.lifecycle_state == Some(LifecycleState::Completed)
}

/// How many of these runs still run, and how many bytes of data those have.
pub(crate) fn running<'a>(states: impl IntoIterator<Item = &'a State>) -> (u64, u64) {
    let states = states.into_iter();
    let running = states.filter(|state| !state.nodes.values().any(closed));
    running.fold((0, 0), |(runs, bytes), state| {
        let data = state.nodes.values().filter_map(|node| node.data.as_ref());
        (runs + 1, bytes + data.map(Vec::len).sum::<usize>() as u64)
    })
}

/// How many runs still run once a log holds these frames, and how many bytes of data they have,
/// as the frames alone say it.
pub(crate) fn counted(frames: impl IntoIterator<Item = impl Into<Bytes>>) -> (u64, u64) {
    counted_on((0, 0), frames)
}

/// The same if `before` is what the frames before these came to.
pub(crate) fn counted_on(
    before: (u64, u64),
    frames: impl IntoIterator<Item = impl Into<Bytes>>,
) -> (u64, u64) {
    let adds = frames.into_iter().map(|frame| {
        let frame = frame.into();
        Record::read(&frame).unwrap().adds()
    });
    let before = (before.0 as i64, before.1 as i64);
    let (runs, bytes) = adds.fold(before, |sum, adds| (sum.0 + adds.0, sum.1 + adds.1));
    (runs.try_into().unwrap(), bytes.try_into().unwrap())
}

fn first<'a>(
    run: RunKey,
    key: &'a ExecutionKey,
    writes: &'a [NodeWrite],
    last_run_row: Option<RunKey>,
) -> Create<'a> {
    let nodes = writes
        .iter()
        .map(|write| NodeChange::new(write, None).unwrap());
    Create {
        run,
        key: Cow::Borrowed(key),
        last_run_row,
        nodes: nodes.collect(),
    }
}

fn state(version: u64, before: Option<&State>, writes: Vec<NodeWrite>) -> State {
    let mut nodes = before.map(|state| state.nodes.clone()).unwrap_or_default();
    nodes.extend(
        writes
            .into_iter()
            .map(|write| (write.encoded_path, write.node)),
    );
    State { version, nodes }
}

/// What the caller says of a run that memory has, when it deletes it.
pub(crate) fn only(run: RunKey) -> DeleteRun {
    DeleteRun {
        run,
        copy: None,
        parts: Vec::new(),
        last_run: None,
    }
}

/// A source that never has a copy.
#[derive(Debug)]
pub(crate) struct NoCopies;

impl CopySource for NoCopies {
    fn copies(&self, _: u8, _: &Residents, _: Room) -> Vec<RunCopy> {
        Vec::new()
    }

    fn refused(&self, _: u8, runs: &[RunKey], _: &AppendError) {
        panic!("nobody has copied {runs:?}");
    }
}

/// What a [`Script`] does at one step of a call. It has nothing of the call any more, so it can
/// wait and call the store itself.
pub(crate) type Turn = Pin<Box<dyn Future<Output = Option<Fault>> + Send>>;

/// The faults of one test: what it does at each step of each call.
pub(crate) struct Script<F>(pub(crate) F);

impl<F> fmt::Debug for Script<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Script")
    }
}

#[async_trait]
impl<F: Fn(Call<'_>, At) -> Turn + Send + Sync> Faults for Script<F> {
    async fn at(&self, call: Call<'_>, step: At) -> Option<Fault> {
        (self.0)(call, step).await
    }
}

/// The turn that does `fault` at once.
pub(crate) fn now(fault: Option<Fault>) -> Turn {
    Box::pin(future::ready(fault))
}

/// The turn of a call that never ends.
pub(crate) fn never() -> Turn {
    Box::pin(future::pending())
}

/// The turn of a call for which the store needs so long.
pub(crate) fn takes(time: Duration) -> Turn {
    Box::pin(async move {
        sleep(time).await;
        None
    })
}

/// All that the logs of a store have ever held, also what appends have taken away by now. So a
/// test can say what a run is although its first changes are in no log any more.
#[derive(Clone, Debug, Default)]
pub(crate) struct Kept(Arc<Mutex<HashMap<u8, Vec<Segment>>>>);

impl Kept {
    /// Everything that `log` has held.
    pub(crate) async fn segments(&self, store: &InMemoryFastPathStore, log: u8) -> Vec<Segment> {
        self.look(store, log).await;
        self.0.lock().unwrap()[&log].clone()
    }

    /// Remember what is new in `log`.
    async fn look(&self, store: &InMemoryFastPathStore, log: u8) {
        let next = |all: &[Segment]| all.last().map_or(0, |segment| segment.number + 1);
        let from = next(self.0.lock().unwrap().entry(log).or_default());
        let new = segments_from(store, log, from).await;
        let mut all = self.0.lock().unwrap();
        let all = all.entry(log).or_default();
        // Two can look at the same time.
        let from = next(all);
        all.extend(new.into_iter().filter(|segment| segment.number >= from));
    }

    /// What was there before the first segment that this knows. `earlier` was another server's.
    pub(crate) fn goes_on_after(&self, earlier: &Self) {
        let earlier = earlier.0.lock().unwrap().clone();
        let mut all = self.0.lock().unwrap();
        for (log, mut segments) in earlier {
            let later = all.entry(log).or_default();
            let first = later.first().map_or(u64::MAX, |segment| segment.number);
            segments.retain(|segment| segment.number < first);
            segments.append(later);
            *later = segments;
        }
    }

    /// `faults`, and a look at a log before each append to it.
    pub(crate) fn beside(
        &self,
        store: &InMemoryFastPathStore,
        faults: Arc<dyn Faults>,
    ) -> Arc<dyn Faults> {
        let (kept, store) = (self.clone(), store.clone());
        Arc::new(Keeping {
            kept,
            store,
            faults,
        })
    }
}

#[derive(Debug)]
struct Keeping {
    kept: Kept,
    store: InMemoryFastPathStore,
    faults: Arc<dyn Faults>,
}

#[async_trait]
impl Faults for Keeping {
    async fn at(&self, call: Call<'_>, step: At) -> Option<Fault> {
        let log = match (&call, step) {
            (Call::Append(append), At::Sent) => Some(append.log),
            _ => None,
        };
        // Once before, because this append can be held up for ever, and once after, because others
        // can have written meanwhile.
        if let Some(log) = log {
            self.kept.look(&self.store, log).await;
        }
        let fault = self.faults.at(call, step).await;
        if let Some(log) = log {
            self.kept.look(&self.store, log).await;
        }
        fault
    }

    fn page(&self, call: Call<'_>, rows: usize) -> usize {
        self.faults.page(call, rows)
    }
}

/// An append that is still on its way to the store, although its sender has given it up.
#[derive(Debug)]
pub(crate) struct Attempt {
    log: u8,
    owner: Uuid,
    first: u64,
    pub(crate) segments: Vec<Segment>,
    stored: Vec<StoreRun>,
    parts: Vec<RunPart>,
    deleted: Vec<DeleteRun>,
    trim: Option<Trim>,
}

impl Attempt {
    pub(crate) fn of(append: Append<'_>) -> Self {
        Self {
            log: append.log,
            owner: append.owner,
            first: append.first,
            segments: append.segments.to_vec(),
            stored: append.stored.to_vec(),
            parts: append.parts.to_vec(),
            deleted: append.deleted.to_vec(),
            trim: append.trim,
        }
    }

    /// It arrives now.
    pub(crate) async fn arrive(self, store: &InMemoryFastPathStore) -> Result<(), AppendError> {
        let append = Append {
            log: self.log,
            owner: self.owner,
            first: self.first,
            segments: &self.segments,
            stored: &self.stored,
            parts: &self.parts,
            deleted: &self.deleted,
            trim: self.trim,
        };
        store.append(append).await
    }
}

/// The whole frames in `segments`, found by putting the segments together and not by the
/// reader that the crate has.
pub(crate) fn frames_of(segments: &[Segment]) -> Vec<Bytes> {
    let mut stretches: Vec<Vec<u8>> = Vec::new();
    for segment in segments {
        match segment.begins {
            Begins::Claim => stretches.push(Vec::new()),
            Begins::Frame => stretches.push(segment.body.clone()),
            Begins::Rest => stretches.last_mut().unwrap().extend(&segment.body),
        }
    }
    let mut frames = Vec::new();
    for stretch in stretches {
        for frame in in_a_row(&stretch) {
            // One that holds others says 0 in place of its form.
            if frame[4] == 0 {
                frames.extend(in_a_row(&frame[5..]).map(Bytes::copy_from_slice));
            } else {
                frames.push(Bytes::copy_from_slice(frame));
            }
        }
    }
    frames
}

/// The frames at the beginning of `bytes`, as far as they are whole.
fn in_a_row(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (length, _) = bytes.split_first_chunk::<4>()?;
        let length = 4 + u32::from_le_bytes(*length) as usize;
        let (frame, after) = bytes.split_at_checked(length)?;
        bytes = after;
        Some(frame)
    })
}

/// Everything that a log holds.
pub(crate) async fn segments_of(store: &InMemoryFastPathStore, log: u8) -> Vec<Segment> {
    segments_from(store, log, 0).await
}

/// The segments of a log from number `from` on.
async fn segments_from(store: &InMemoryFastPathStore, log: u8, mut from: u64) -> Vec<Segment> {
    let mut segments: Vec<Segment> = Vec::new();
    loop {
        let page = store.segments(log, from, usize::MAX).await.unwrap();
        let Some(last) = page.last() else {
            return segments;
        };
        from = last.number + 1;
        segments.extend(page);
    }
}

/// What a start makes of what `log` holds, before it has loaded any copy.
pub(crate) async fn read_again(store: &InMemoryFastPathStore, log: u8) -> Table {
    let rows = store.logs().await.unwrap();
    let row = rows.iter().find(|row| row.log == log).unwrap();
    let mut table = Table::that_reads(row);
    let mut reader = FrameReader::default();
    for segment in segments_of(store, log).await {
        table.tail.grows(&segment);
        for (from, frame) in reader.read(segment).unwrap() {
            table.apply(from, &frame).unwrap();
        }
    }
    table
}

/// All runs of `log` that can be found again in the store: what is left of the log, on top of the
/// copies.
pub(crate) async fn found_again(store: &InMemoryFastPathStore, log: u8) -> Table {
    let mut table = read_again(store, log).await;
    let rows = store.runs_of(namespace(), usize::MAX).await.unwrap();
    for row in rows {
        let row = store.run(row.run).await.unwrap().unwrap();
        if row.log == log {
            let (key, copy, nodes) = stored::read(&row).unwrap();
            table.load(row.run, key, copy, nodes).unwrap();
        }
    }
    let cut: Vec<RunKey> = table.cut().collect();
    assert_eq!(cut, [], "their beginnings are gone, and they have no copy");
    table
}

/// Make `owner` the owner of `log`, whoever has it, and write its claim. Gives the number after
/// that.
pub(crate) async fn taken(store: &InMemoryFastPathStore, log: u8, owner: Uuid) -> u64 {
    let rows = store.logs().await.unwrap();
    let previous = rows.iter().find(|row| row.log == log).map(|row| row.owner);
    let row = store.take_over(log, owner, previous).await.unwrap();
    assert_eq!(row.owner, owner);
    let segments = segments_of(store, log).await;
    let last = segments.last().map(|segment| segment.number + 1);
    let number = last.unwrap_or(row.first_segment);
    let claim = Claim::new(owner).body();
    store.claim(log, owner, number, &claim).await.unwrap();
    number + 1
}

/// The row of `run` has `body` in it from now on, whatever that is, and no parts. No server may
/// have the log of the run.
pub(crate) async fn replace_row(store: &InMemoryFastPathStore, run: RunKey, body: Vec<u8>) {
    let row = store.run(run).await.unwrap().unwrap();
    let StoredRunRow {
        log,
        namespace,
        version,
        place,
        ..
    } = row;
    let owner = Uuid::from_u128(1);
    let first = taken(store, log, owner).await;
    let finished = matches!(place, Place::Finished { .. });
    let record = Record::Stored {
        run,
        copy: StoredCopy {
            version,
            finished,
            parts: Vec::new(),
        },
        last_run: true,
        visibility_owed: false,
    };
    let row = StoreRun {
        run,
        namespace,
        version,
        place,
        parts: 0,
        body,
        replaces: Some(match finished {
            true => RunTable::Finished,
            false => RunTable::Active,
        }),
        last_run: None,
    };
    let append = Append {
        log,
        owner,
        first,
        segments: &[Segment {
            number: first,
            begins: Begins::Frame,
            body: record.frame().unwrap().to_vec(),
        }],
        stored: &[row],
        parts: &[],
        deleted: &[],
        trim: None,
    };
    store.append(append).await.unwrap();
}

/// The runs of a table as this module sees them.
pub(crate) fn states_of(table: &Table) -> BTreeMap<RunKey, State> {
    let runs = table.runs().map(|(run, resident)| {
        let (version, nodes) = (resident.version(), resident.nodes().clone());
        (run, State { version, nodes })
    });
    runs.collect()
}

/// The lines of the log output, for `tracing::subscriber::set_default`.
#[derive(Clone, Debug, Default)]
pub(crate) struct Lines(Arc<Mutex<Vec<String>>>);

impl Lines {
    /// Those that have `text` in them.
    pub(crate) fn with(&self, text: &str) -> Vec<String> {
        let lines = self
            .0
            .lock()
            .expect("no test panics while it writes a line");
        let with = lines.iter().filter(|line| line.contains(text));
        with.cloned().collect()
    }
}

impl Subscriber for Lines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = event.metadata().level().to_string();
        event.record(&mut |field: &Field, value: &dyn fmt::Debug| {
            line += &format!(" {field}={value:?}");
        });
        let mut lines = self
            .0
            .lock()
            .expect("no test panics while it writes a line");
        lines.push(line);
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// Run `test` on a paused clock.
pub(crate) fn on_a_paused_clock<T>(test: impl Future<Output = T>) -> T {
    paused_runtime().block_on(test)
}

/// A runtime of one thread with a paused clock of its own.
pub(crate) fn paused_runtime() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_time().start_paused(true).build().unwrap()
}

/// Let `time` pass on the paused clock, in steps, so that what falls due in between has happened
/// by about then.
pub(crate) async fn pass(time: Duration) {
    const STEPS: u32 = 50;
    for _ in 0..STEPS {
        advance(time / STEPS).await;
        turns().await;
    }
}

/// Let every task go on as far as it can without time passing.
pub(crate) async fn turns() {
    for _ in 0..50 {
        yield_now().await;
    }
}
