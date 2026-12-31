//! The logs as the store of the CHASM engine.
//!
//! The engine loads the nodes of an execution, works out what a change makes of them, and hands
//! the result to its store. Here loading is a look into memory, and storing is a record in a log
//! ([`Logs::write`]).
//!
//! **A change has its workflow ID to itself.** The engine can also do without that: if another
//! change came between its load and its commit, it does its work again. That is right for a
//! store that answers at once. An append takes about 12 ms and carries the changes of many
//! executions, but of those that began from the same state of one execution only one could count.
//! The others would begin again after each append, and the engine gives up after 16 times. So
//! whoever changes an execution takes the lock of its workflow ID first, then reads, and hands
//! the lock over together with the commit (`committing`). The versions that the engine wants
//! checked always fit then.
//!
//! **An execution's place follows from its key.** Its business ID is the ID of a workflow, for a
//! workflow's run and for the callback deliveries of one. The log goes by that ID, so everything
//! about a workflow is in one log ([`place`]).

use std::{
    borrow::Cow,
    cell::RefCell,
    future::Future,
    sync::{Arc, Weak},
};

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, VersionedTransition};
use tokeira_storage::{
    ChasmNodeRepository, CurrentExecution, CurrentExecutionCursor, CurrentRun, ExpectedVersion,
    NodePersistOutcome, NodeWrite,
};
use tokeira_types::{NamespaceId, RunId, RunKey, Uuid, WorkflowId};

use crate::{
    record::{Change, Create, NodeChange, ROOT, Record, has_ended, log_for},
    residents::{IdGuard, Resident, Table, id_hash},
    serving::Logs,
    writer::{Entry, WriteError},
};

#[cfg(test)]
mod tests;

/// In which log an execution is, and under which key.
///
/// # Errors
///
/// If its namespace or its run ID is no UUID. The server makes both, so that is a defect.
pub fn place(key: &ExecutionKey) -> Result<(u8, RunKey)> {
    let uuid = |what, text: &str| {
        Uuid::parse_str(text).with_context(|| format!("the {what} of an execution is {text:?}"))
    };
    let namespace = NamespaceId(uuid("namespace", &key.namespace_id)?);
    let run = RunId(uuid("run ID", &key.run_id)?);
    let workflow = WorkflowId(key.business_id.clone());
    Ok((
        log_for(&key.namespace_id, &key.business_id),
        RunKey::derive(namespace, &workflow, run).on_fast_path(),
    ))
}

/// What a change brings to its commit, and what became of that.
#[derive(Debug)]
struct Commit {
    guard: Option<IdGuard>,
    refused: Option<WriteError>,
}

tokio::task_local! {
    /// The engine has no argument for either, and turns the errors of its store into text. A
    /// caller has to tell them apart: a log that takes nothing at the moment is asked again.
    static COMMIT: RefCell<Commit>;

    /// Whoever wants what this task does, if that isn't the one who waits for it
    /// ([`Entry::for_caller`]). The engine has no argument for this either.
    pub(crate) static CALLER: Weak<()>;
}

/// Carry out `change`, which makes one commit at most. `guard` has the workflow ID of its
/// execution, and goes into the log with the commit. If there is none, it is let go at the end.
///
/// The second value says why the log didn't take the commit.
pub(crate) async fn committing<T>(
    guard: IdGuard,
    change: impl Future<Output = T>,
) -> (T, Option<WriteError>) {
    let commit = Commit {
        guard: Some(guard),
        refused: None,
    };
    let carried_out = async {
        let result = change.await;
        let refused = COMMIT.with(|commit| commit.borrow_mut().refused.take());
        (result, refused)
    };
    COMMIT.scope(RefCell::new(commit), carried_out).await
}

/// The executions of a store's logs, for the CHASM engine.
#[derive(Debug)]
pub struct LogNodes {
    logs: Arc<Logs>,
}

impl LogNodes {
    /// The executions of `logs`.
    #[must_use]
    pub fn new(logs: Arc<Logs>) -> Self {
        Self { logs }
    }

    async fn commit(&self, log: u8, record: Record<'_>) -> Result<NodePersistOutcome> {
        // Before the first wait, because the record borrows what isn't sent to other threads.
        let frame = record.frame();
        drop(record);
        let guard = COMMIT
            .try_with(|commit| commit.borrow_mut().guard.take())
            .ok()
            .flatten()
            .context("a change of the fast path came without the lock of its workflow ID")?;
        let written = match frame {
            Ok(frame) => {
                let caller = CALLER.try_with(Weak::clone).ok();
                let entry = Entry::change(frame, Some(guard)).for_caller(caller);
                self.logs.write(log, entry).await
            }
            Err(error) => Err(WriteError::ChangeRefused(error.to_string())),
        };
        if let Err(error) = written {
            COMMIT.with(|commit| commit.borrow_mut().refused = Some(error.clone()));
            return Err(error.into());
        }
        Ok(NodePersistOutcome::Applied)
    }
}

/// What `batch` makes of `resident`. `None` if that isn't what the batch was made from.
fn change_of<'a>(
    run: RunKey,
    resident: &Resident,
    batch: &'a [NodeWrite],
) -> Result<Option<Change<'a>>> {
    let Some(nodes) = changes_of(Some(resident), batch)? else {
        return Ok(None);
    };
    let ended = |root: Option<&ChasmNode>| root.is_some_and(|root| has_ended(&root.metadata));
    let root = batch.iter().find(|write| write.encoded_path == ROOT);
    let ends = ended(root.map(|write| &write.node)) && !ended(resident.nodes().get(ROOT));
    Ok(Some(Change {
        run,
        version: resident.version() + 1,
        closes: ends.then(|| resident.data_bytes() as u64),
        nodes,
    }))
}

/// The first change of an execution. `None` if there is one with its key.
fn create_of<'a>(
    table: &Table,
    key: &'a ExecutionKey,
    archetype: u32,
    batch: &'a [NodeWrite],
) -> Result<Option<Create<'a>>> {
    let (_, run) = place(key)?;
    let Some(nodes) = changes_of(table.get(run), batch)? else {
        return Ok(None);
    };
    let id = id_hash(&key.namespace_id, archetype, &key.business_id);
    Ok(Some(Create {
        run,
        key: Cow::Borrowed(key),
        last_run_row: table.last_run(id).and_then(|last| last.row),
        nodes,
    }))
}

fn changes_of<'a>(
    resident: Option<&Resident>,
    batch: &'a [NodeWrite],
) -> Result<Option<Vec<NodeChange<'a>>>> {
    let mut nodes = Vec::with_capacity(batch.len());
    for write in batch {
        let before = resident.and_then(|resident| resident.nodes().get(&write.encoded_path));
        let expected = match write.expected {
            ExpectedVersion::Absent => None,
            ExpectedVersion::Vt(version) => Some(version),
        };
        if before.map(|node| node.metadata.versioned_transition) != expected {
            return Ok(None);
        }
        nodes.push(NodeChange::new(write, before)?);
    }
    Ok(Some(nodes))
}

/// The last run of a workflow ID, as the engine wants to know it. The request ID of its start is
/// left out: the fast path decides by it before it gives the engine a start.
fn current(table: &Table, key: (&str, u32, &str)) -> Option<CurrentRun> {
    let (namespace, archetype, business_id) = key;
    let last = table.last_run(id_hash(namespace, archetype, business_id))?;
    let resident = table.get(last.run)?;
    let root = &resident.nodes().get(ROOT)?.metadata;
    Some(CurrentRun {
        run_id: resident.key()?.run_id.clone(),
        request_id: String::new(),
        status: root.lifecycle_state?,
        vt_epoch: root.initial_versioned_transition,
    })
}

fn conflict(reason: &str) -> NodePersistOutcome {
    NodePersistOutcome::Conflict {
        reason: reason.to_owned(),
    }
}

/// The engine asks its store for some things that the fast path does in a way of its own. If
/// one of them is asked for here, something is wired wrongly.
fn not_here<T>(what: &str) -> Result<T> {
    bail!("the logs of the fast path have no way to {what}")
}

#[async_trait]
impl ChasmNodeRepository for LogNodes {
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome> {
        let (log, run) = place(key)?;
        let change = {
            let table = self.logs.residents().table(log);
            let resident = table.get(run);
            resident.map(|resident| change_of(run, resident, &batch))
        };
        match change.transpose()?.flatten() {
            Some(change) => self.commit(log, Record::Change(change)).await,
            None => Ok(conflict("the execution isn't as it was read")),
        }
    }

    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        _current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome> {
        let (log, _) = place(key)?;
        let create = {
            let table = self.logs.residents().table(log);
            let id = (&*key.namespace_id, archetype_id, &*key.business_id);
            if current(&table, id) == expected_current {
                create_of(&table, key, archetype_id, &batch)?
            } else {
                None
            }
        };
        match create {
            Some(create) => self.commit(log, Record::Create(create)).await,
            None => Ok(conflict("the workflow ID isn't as it was read")),
        }
    }

    async fn persist_continuation(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        close: Vec<NodeWrite>,
        batch: Vec<NodeWrite>,
        _current: CurrentRun,
        closing: CurrentRun,
    ) -> Result<NodePersistOutcome> {
        let (log, _) = place(key)?;
        let closed = ExecutionKey::new(&*key.namespace_id, &*key.business_id, &*closing.run_id);
        let (_, closed) = place(&closed)?;
        let both = {
            let table = self.logs.residents().table(log);
            let id = (&*key.namespace_id, archetype_id, &*key.business_id);
            match table.get(closed) {
                Some(resident) if current(&table, id) == Some(closing) => change_of(
                    closed, resident, &close,
                )?
                .zip(create_of(&table, key, archetype_id, &batch)?),
                _ => None,
            }
        };
        match both {
            Some((close, start)) => {
                self.commit(log, Record::CloseAndStart { close, start })
                    .await
            }
            None => Ok(conflict("the run that closes isn't as it was read")),
        }
    }

    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        let table = self
            .logs
            .residents()
            .table(log_for(namespace_id, business_id));
        Ok(current(&table, (namespace_id, archetype_id, business_id)))
    }

    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let (log, run) = place(key)?;
        let table = self.logs.residents().table(log);
        Ok(table.get(run).map_or_else(Vec::new, |resident| {
            let nodes = resident.nodes().iter();
            nodes
                .map(|(path, node)| (path.clone(), node.clone()))
                .collect()
        }))
    }

    async fn load_subtree(
        &self,
        _key: &ExecutionKey,
        _encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        not_here("load a part of an execution")
    }

    async fn scan_current_executions(
        &self,
        _status: LifecycleState,
        _after: Option<CurrentExecutionCursor>,
        _limit: usize,
    ) -> Result<Vec<CurrentExecution>> {
        not_here("list the last runs in pages")
    }

    async fn forget_replaced_execution(
        &self,
        _key: &ExecutionKey,
        _archetype_id: u32,
    ) -> Result<()> {
        not_here("forget a run that another one has followed")
    }

    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>> {
        not_here("count the kinds of executions")
    }

    async fn delete_execution(
        &self,
        _key: &ExecutionKey,
        _root: Option<VersionedTransition>,
    ) -> Result<NodePersistOutcome> {
        not_here("delete an execution for the engine")
    }

    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>> {
        not_here("list all executions")
    }

    async fn namespace_executions(
        &self,
        _namespace_id: &str,
        _after: Option<&ExecutionKey>,
        _limit: usize,
    ) -> Result<Vec<ExecutionKey>> {
        not_here("list the executions of a namespace")
    }
}
