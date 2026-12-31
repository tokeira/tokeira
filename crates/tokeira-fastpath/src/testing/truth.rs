//! What the store holds, worked out from its bytes alone.
//!
//! A [`Truth`] reads a log whenever an append has got through, before the server hears of it. It
//! puts the frames together and makes the runs of them by itself. So a test can say at each moment
//! what is durable, whatever the server believes. It also keeps every state that a run has had, so
//! a test can say of an answer that it was right at some moment.
//!
//! What can never be right is found here as well: a change that counts twice, a history that loses
//! an event, two runs of one workflow at a time, a key that doesn't say that its run is on the
//! fast path. The store's hook reads, and nobody hears a panic there, so these are written down
//! and [`Truth::check`] says them.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context as _, Result, ensure};
use prost::Message as _;
use tokeira_chasm::{
    ChasmNode, Component as _, EngineComponent as _, ExecutionKey, archetype_id_for_fqn,
};
use tokeira_kernel::{HistoryEvent, HistoryEventKind, WorkflowState};
use tokeira_storage::fast_path::{
    Begins, FastPathStore as _, InMemoryFastPathStore, LOGS, Segment,
};
use tokeira_types::{NamespaceId, RunId, RunKey, Uuid, WorkflowId};

use super::{State, frames_of};
use crate::{
    nodes::place,
    record::{Change, Create, NodeChange, Nodes, ROOT, Record},
    successor::continues,
    workflow::{CrossRunEffect, WorkflowData, WorkflowRun},
};

/// A workflow ID in its namespace.
pub(crate) type Name = (NamespaceId, String);

/// Everything that is durable, and was.
#[derive(Debug, Default)]
pub(crate) struct Truth {
    logs: [Log; LOGS as usize],
    runs: BTreeMap<RunKey, Run>,
    /// The runs of each workflow, the oldest first.
    names: HashMap<Name, Vec<RunKey>>,
    wrong: Vec<String>,
}

/// How far a log has been read.
#[derive(Debug, Default)]
struct Log {
    next: u64,
    /// The segments since the last one with which a frame begins.
    open: Vec<Segment>,
    /// How many frames of those have been read.
    read: usize,
}

/// An execution: a workflow's run, or the deliveries of its callbacks.
#[derive(Debug)]
struct Run {
    key: ExecutionKey,
    now: State,
    workflow: Option<Workflow>,
}

/// What a workflow's run was at each of its changes.
#[derive(Debug, Default)]
pub(crate) struct Workflow {
    pub(crate) start_request_id: String,
    pub(crate) history: Vec<HistoryEvent>,
    pub(crate) versions: Vec<Version>,
}

/// What one change has made of a run.
#[derive(Debug)]
pub(crate) struct Version {
    pub(crate) state: WorkflowState,
    /// The same without what a start forgets.
    pub(crate) recalled: WorkflowState,
    /// How many events of [`Workflow::history`] it has.
    pub(crate) events: usize,
    /// Whether the run refuses signals and updates because it is about to close.
    pub(crate) closing: bool,
    /// What its close has left to do.
    pub(crate) post_close: Vec<CrossRunEffect>,
}

impl Workflow {
    pub(crate) fn now(&self) -> &Version {
        self.versions.last().expect("a run begins with a version")
    }

    pub(crate) fn state(&self) -> &WorkflowState {
        &self.now().state
    }

    /// Whether it has closed and no other run goes on for it.
    pub(crate) fn ends_for_good(&self) -> bool {
        let last = self.history.last().map(|event| &event.kind);
        !self.state().is_open() && last.is_some_and(|kind| continues(kind) == Some(false))
    }

    /// Whether one of its events up to `version` is so, or one that waits for its workflow task
    /// to end.
    pub(crate) fn has(&self, version: &Version, is_so: impl Fn(&HistoryEventKind) -> bool) -> bool {
        let written = self.history[..version.events].iter().map(|it| &it.kind);
        let buffered = version.state.buffered_events.iter().map(|it| &it.kind);
        written.chain(buffered).any(is_so)
    }

    /// How many of its events are so.
    pub(crate) fn count(&self, is_so: impl Fn(&HistoryEventKind) -> bool) -> usize {
        self.history.iter().filter(|it| is_so(&it.kind)).count()
    }
}

/// Whether `kind` says that a workflow task came to nothing. Only its first attempt leaves such an
/// event.
pub(crate) fn gives_a_task_up(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::WorkflowTaskFailed { .. } | HistoryEventKind::WorkflowTaskTimedOut { .. }
    )
}

/// The name of the workflow that `key` belongs to.
fn name_of(key: &ExecutionKey) -> Result<Name> {
    let namespace = Uuid::parse_str(&key.namespace_id)?;
    Ok((NamespaceId(namespace), key.business_id.clone()))
}

impl Truth {
    /// Read what has come into `log`.
    pub(crate) async fn read(
        this: &std::sync::Mutex<Self>,
        store: &InMemoryFastPathStore,
        log: u8,
    ) {
        // A client that finds something wrong can panic while it looks at this.
        let locked = || this.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let from = locked().logs[usize::from(log)].next;
        let new = store.segments(log, from, usize::MAX).await;
        let new = new.expect("a store without faults answers");
        locked().take(log, new);
    }

    fn take(&mut self, log: u8, segments: Vec<Segment>) {
        for segment in segments {
            let it = &mut self.logs[usize::from(log)];
            // Two servers can have written at the same moment, and then each has it read.
            if segment.number < it.next {
                continue;
            }
            it.next = segment.number + 1;
            if segment.begins != Begins::Rest {
                it.open.clear();
                it.read = 0;
            }
            it.open.push(segment);
            let frames = frames_of(&it.open);
            let before = std::mem::replace(&mut it.read, frames.len());
            for frame in &frames[before..] {
                if let Err(error) = self.fold(log, frame) {
                    self.wrong.push(format!("log {log}: {error:#}"));
                }
            }
        }
    }

    fn fold(&mut self, log: u8, frame: &[u8]) -> Result<()> {
        match Record::read(frame)? {
            Record::Create(start) => self.begin(log, start),
            Record::Change(change) => self.change(log, change),
            Record::CloseAndStart { close, start } => {
                let closes = close.run;
                self.change(log, close)?;
                let next = start.run;
                self.begin(log, start)?;
                let state = self.workflow(closes).map(Workflow::state);
                ensure!(state.is_some_and(|it| !it.is_open()), "{closes:?} goes on");
                let first = |run| self.workflow(run).map(|it| it.state().first_run());
                ensure!(first(closes) == first(next), "{next:?} is of another chain");
                Ok(())
            }
            Record::Deleted { run, .. } => {
                let gone = self
                    .runs
                    .remove(&run)
                    .context("nobody can delete it twice")?;
                if let Some(runs) = self.names.get_mut(&name_of(&gone.key)?) {
                    runs.retain(|it| *it != run);
                }
                Ok(())
            }
            // These say where a run is, and nothing new of it.
            Record::StoredPart { .. } | Record::Stored { .. } => Ok(()),
            Record::Whole(whole) => {
                let run = self.runs.get(&whole.run).context("nobody has begun it")?;
                let all = super::nodes_of(whole.nodes);
                ensure!(
                    run.now.version == whole.version && run.now.nodes == all,
                    "all of {:?} isn't what it is",
                    whole.run
                );
                Ok(())
            }
        }
    }

    fn begin(&mut self, log: u8, start: Create<'_>) -> Result<()> {
        let (run, key) = (start.run, start.key.into_owned());
        // Whoever has made this key: it says that the run is on the fast path, and it is the one
        // that anybody else would make for this run.
        let (own_log, own) = place(&key)?;
        ensure!(
            run == own && run.is_on_fast_path(),
            "{run:?} has another key"
        );
        ensure!(log == own_log, "{run:?} is in another log");
        let (namespace, workflow_id) = name_of(&key)?;
        let run_id = RunId(Uuid::parse_str(&key.run_id)?);
        let plain = RunKey::derive(namespace, &WorkflowId(workflow_id.clone()), run_id);
        ensure!(
            !plain.is_on_fast_path() && plain != run,
            "{run:?} has no mark"
        );

        ensure!(!self.runs.contains_key(&run), "{run:?} begins twice");
        let runs = self.names.entry((namespace, workflow_id)).or_default();
        let is_workflow = start.nodes.iter().any(|node| {
            node.path == ROOT
                && node.metadata.component_type_id == archetype_id_for_fqn(WorkflowRun::FQN)
        });
        if is_workflow {
            let open = |run: &&RunKey| self.runs[*run].workflow.as_ref().unwrap().state().is_open();
            let open = runs.iter().find(open);
            ensure!(open.is_none(), "{run:?} begins while {open:?} runs");
            runs.push(run);
        }
        let new = Run {
            key,
            now: State {
                version: 0,
                nodes: Nodes::new(),
            },
            workflow: is_workflow.then(Workflow::default),
        };
        self.runs.insert(run, new);
        self.go_on(run, 1, start.nodes)
    }

    fn change(&mut self, log: u8, change: Change<'_>) -> Result<()> {
        let run = self.runs.get(&change.run).context("nobody has begun it")?;
        ensure!(place(&run.key)?.0 == log, "{:?} is in two logs", change.run);
        self.go_on(change.run, change.version, change.nodes)
    }

    /// The run `run` gets to `version` with `nodes`.
    fn go_on(&mut self, run: RunKey, version: u64, nodes: Vec<NodeChange<'_>>) -> Result<()> {
        let it = self.runs.get_mut(&run).context("nobody has begun it")?;
        ensure!(
            version == it.now.version + 1,
            "{run:?} gets from {} to {version}",
            it.now.version
        );
        it.now.version = version;
        for node in nodes {
            let had = it.now.nodes.get(node.path);
            let had = had.map(|node| node.data.as_deref().unwrap_or_default());
            let was = had.map(|data| data.len() as u32);
            ensure!(
                node.was == was,
                "{run:?} had {was:?} bytes, not {:?}",
                node.was
            );
            let kept = &had.unwrap_or_default()[..node.keep as usize];
            let data = node.rest.map(|rest| [kept, rest].concat());
            let metadata = node.metadata.into_owned();
            let node_now = ChasmNode { metadata, data };
            it.now.nodes.insert(node.path.to_vec(), node_now);
        }
        let Some(workflow) = &mut it.workflow else {
            return Ok(());
        };
        let root = it.now.nodes[ROOT].data.as_deref().unwrap_or_default();
        workflow.go_on(run, root)
    }

    /// What was wrong at any time.
    pub(crate) fn check(&self) {
        assert!(self.wrong.is_empty(), "{:#?}", self.wrong);
    }

    /// What memory should have.
    pub(crate) fn runs(&self) -> BTreeMap<RunKey, State> {
        let runs = self.runs.iter();
        runs.map(|(run, it)| (*run, it.now.clone())).collect()
    }

    pub(crate) fn workflow(&self, run: RunKey) -> Option<&Workflow> {
        self.runs.get(&run)?.workflow.as_ref()
    }

    pub(crate) fn workflows(&self) -> impl Iterator<Item = (RunKey, &Workflow)> {
        let runs = self.runs.iter();
        runs.filter_map(|(run, it)| Some((*run, it.workflow.as_ref()?)))
    }

    /// How many runs have had callbacks to deliver.
    pub(crate) fn deliveries(&self) -> usize {
        let runs = self.runs.values();
        runs.filter(|it| it.workflow.is_none()).count()
    }

    /// The runs of a workflow, the oldest first.
    pub(crate) fn runs_of(&self, name: &Name) -> &[RunKey] {
        self.names.get(name).map_or(&[], Vec::as_slice)
    }
}

impl Workflow {
    /// The run is what `root` says.
    fn go_on(&mut self, run: RunKey, root: &[u8]) -> Result<()> {
        let mut now = WorkflowRun::from_data(WorkflowData::decode(root)?);
        let state = now.state()?.context("a run begins with its start")?.clone();
        ensure!(
            now.run_key()? == run && state.run_key == run,
            "{run:?} believes that it is {:?}",
            state.run_key
        );
        let parent = state.parent_run_key;
        ensure!(
            parent.is_none_or(RunKey::is_on_fast_path),
            "{run:?} has the parent {parent:?}"
        );
        let history: Vec<_> = now.history()?.into_iter().map(|(event, _)| event).collect();
        ensure!(
            history.starts_with(&self.history),
            "the history of {run:?} has lost something"
        );
        let numbers = history.iter().map(|event| event.event_id);
        ensure!(numbers.eq(1..=state.last_event_id), "{run:?} has a gap");
        match self.versions.last() {
            None => self.start_request_id = now.start_request_id()?.to_owned(),
            Some(before) if !before.state.is_open() => ensure!(
                history.len() == self.history.len() && state.status == before.state.status,
                "{run:?} goes on after its end"
            ),
            Some(_) => {}
        }
        ensure!(
            now.start_request_id()? == self.start_request_id,
            "{run:?} has another start request"
        );
        let (closing, post_close) = (now.closing()?, now.post_close()?);
        now.forget_volatile()?;
        self.versions.push(Version {
            recalled: now.take_state()?.context("it only forgets")?,
            state,
            events: history.len(),
            closing,
            post_close,
        });
        self.history = history;
        Ok(())
    }
}
