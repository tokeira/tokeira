//! A small state for tests, in place of the workflows.
//!
//! [`World`] makes changes of runs and remembers for each frame what the runs are once the log
//! has it. So a test can say from the log's bytes alone what memory should have, without the
//! code that it tests.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fmt, future,
    pin::Pin,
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
        Begins, Call, FastPathStore, Fault, Faults, InMemoryFastPathStore, Segment, Step as At,
    },
};
use tokeira_types::RunKey;
use tokio::task::yield_now;
use uuid::Uuid;

use crate::{
    record::{Change, Claim, Create, NodeChange, Nodes, Record, StoredCopy, Whole},
    residents::Table,
};

/// The namespace of all runs here.
pub(crate) const NAMESPACE: &str = "0b5a3f0e-6a0c-4f43-9a57-6d0f3d0c1a11";
/// Their kind.
pub(crate) const ARCHETYPE: u32 = 7;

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
#[derive(Debug, Default)]
pub(crate) struct World {
    effects: HashMap<Bytes, Vec<Effect>>,
    keys: BTreeMap<RunKey, ExecutionKey>,
    /// Counts what was made, so that no two frames are the same.
    made: u32,
}

impl World {
    pub(crate) fn key(&self, run: RunKey) -> &ExecutionKey {
        &self.keys[&run]
    }

    pub(crate) fn create(
        &mut self,
        workflow_id: &str,
        step: Step,
        had_last_run: bool,
    ) -> (RunKey, Bytes) {
        let (run, writes) = self.begin(workflow_id, step);
        let frame = Record::Create(first(run, &self.keys[&run], &writes, had_last_run));
        let frame = frame.frame().unwrap();
        self.remember(&frame, vec![(run, Some(state(1, None, writes)))]);
        (run, frame)
    }

    pub(crate) fn change(&mut self, run: RunKey, before: &State, step: Step) -> Bytes {
        let writes = self.write(Some(before), step);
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
        had_last_run: bool,
    ) -> (RunKey, Bytes) {
        let step = |closes| Step { bytes: 40, closes };
        let close = self.write(Some(before), step(true));
        let workflow_id = self.keys[&run].business_id.clone();
        let (next, start) = self.begin(&workflow_id, step(false));
        let frame = Record::CloseAndStart {
            close: change(run, before, &close),
            start: first(next, &self.keys[&next], &start, had_last_run),
        };
        let frame = frame.frame().unwrap();
        let closed = state(before.version + 1, Some(before), close);
        let started = state(1, None, start);
        self.remember(&frame, vec![(run, Some(closed)), (next, Some(started))]);
        (next, frame)
    }

    pub(crate) fn whole(
        &mut self,
        run: RunKey,
        now: &State,
        had_last_run: Option<bool>,
        copy: Option<StoredCopy>,
    ) -> Bytes {
        let writes: Vec<_> = now
            .nodes
            .iter()
            .map(|(path, node)| node_write(path, node.metadata.clone(), node.data.clone()))
            .collect();
        let nodes = writes
            .iter()
            .map(|write| NodeChange::new(write, None).unwrap());
        let frame = Record::Whole(Whole {
            run,
            key: Cow::Borrowed(&self.keys[&run]),
            version: now.version,
            had_last_run,
            copy,
            nodes: nodes.collect(),
        });
        let frame = frame.frame().unwrap();
        self.remember(&frame, vec![(run, Some(now.clone()))]);
        frame
    }

    pub(crate) fn deleted(&mut self, run: RunKey) -> Bytes {
        let frame = Record::Deleted { run }.frame().unwrap();
        self.effects.insert(frame.clone(), vec![(run, None)]);
        frame
    }

    /// What the runs are if a log holds these frames, in this order.
    pub(crate) fn after(&self, frames: impl IntoIterator<Item = Bytes>) -> BTreeMap<RunKey, State> {
        let mut runs = BTreeMap::new();
        for frame in frames {
            for (run, state) in self.effects.get(&frame).into_iter().flatten() {
                match state {
                    Some(state) => runs.insert(*run, state.clone()),
                    None => runs.remove(run),
                };
            }
        }
        runs
    }

    fn remember(&mut self, frame: &Bytes, effects: Vec<Effect>) {
        let before = self.effects.insert(frame.clone(), effects);
        assert!(before.is_none(), "no two changes are the same");
    }

    fn begin(&mut self, workflow_id: &str, step: Step) -> (RunKey, Vec<NodeWrite>) {
        self.made += 1;
        let id = Uuid::from_u128(u128::from(self.made));
        let run = RunKey(id);
        let key = ExecutionKey::new(NAMESPACE, workflow_id, id.to_string());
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
        let mut writes = vec![node_write(b"", metadata(made, Some(state)), Some(history))];
        if made.is_multiple_of(3) {
            let data = made.is_multiple_of(2).then(|| made.to_le_bytes().to_vec());
            writes.push(node_write(b"child", metadata(made, None), data));
        }
        writes
    }
}

fn metadata(made: u32, state: Option<LifecycleState>) -> NodeMetadata {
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
    Change {
        run,
        version: before.version + 1,
        nodes: nodes.collect(),
    }
}

fn first<'a>(
    run: RunKey,
    key: &'a ExecutionKey,
    writes: &'a [NodeWrite],
    had_last_run: bool,
) -> Create<'a> {
    let nodes = writes
        .iter()
        .map(|write| NodeChange::new(write, None).unwrap());
    Create {
        run,
        key: Cow::Borrowed(key),
        had_last_run,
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
        let mut rest = stretch.as_slice();
        while let Some((length, _)) = rest.split_first_chunk::<4>() {
            let length = 4 + u32::from_le_bytes(*length) as usize;
            let Some((frame, after)) = rest.split_at_checked(length) else {
                break;
            };
            frames.push(Bytes::copy_from_slice(frame));
            rest = after;
        }
    }
    frames
}

/// Everything that a log holds.
pub(crate) async fn segments_of(store: &InMemoryFastPathStore, log: u8) -> Vec<Segment> {
    let mut segments: Vec<Segment> = Vec::new();
    loop {
        let from = segments.last().map_or(0, |segment| segment.number + 1);
        let page = store.segments(log, from, usize::MAX).await.unwrap();
        if page.is_empty() {
            return segments;
        }
        segments.extend(page);
    }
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

/// The runs of a table as this module sees them.
pub(crate) fn states_of(table: &Table) -> BTreeMap<RunKey, State> {
    let runs = table.runs().map(|(run, resident)| {
        let (version, nodes) = (resident.version(), resident.nodes().clone());
        (run, State { version, nodes })
    });
    runs.collect()
}

/// Let every task go on as far as it can without time passing.
pub(crate) async fn turns() {
    for _ in 0..50 {
        yield_now().await;
    }
}
