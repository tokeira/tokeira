//! The CHASM node store: encoded-path-keyed node rows with write-only-dirty-node
//! persistence and optimistic-concurrency (CAS) fencing.
//!
//! This is the storage half of the CHASM substrate (design "Storage Design";
//! Requirement 9). The pure [`tokeira_chasm`] crate computes *what* a transition
//! changes (a [`TransitionResult`](tokeira_chasm::TransitionResult) carrying the
//! dirty-node set); this module persists exactly those nodes, each write fenced on
//! the node's prior [`VersionedTransition`] (Requirement 9.3–9.6). It never decides
//! transition correctness — that is the pure crate's job — and it never owns the
//! *when*/*under-what-fence* of a commit, which is the runtime's job
//! (`crates/tokeira-storage/AGENTS.md`).
//!
//! The trait is backend-agnostic. The in-memory [`InMemoryChasmNodeStore`] is the
//! verification vehicle the CHASM engine integration tests run over (design
//! Verification; spec task 15.1); the DSQL implementation persists the same
//! semantics against the `chasm_node` table (migration `V049`) and lives behind the
//! `dsql` feature. Current-run pointers are keyed by namespace, archetype and
//! business id, and are committed with new nodes.
//!
//! ## The CAS-fenced, all-or-nothing batch
//!
//! [`persist_dirty`](ChasmNodeRepository::persist_dirty) takes the whole dirty-node
//! batch for one transition and applies it atomically: every write is checked
//! against its [`ExpectedVersion`] first, and if **any** check fails the batch is
//! rejected as [`NodePersistOutcome::Conflict`] with **no** partial write
//! (Requirement 9.5, 9.6). The runtime responds to a conflict by reloading the
//! execution and re-running the transition — never by force-overwriting. This is
//! the same fenced-commit posture as the workflow `RunRepository`, specialized to
//! the per-node VT stamp.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
};

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use uuid::Uuid;

/// The compare-and-set precondition for persisting one dirty node (Requirement
/// 9.4). It fences a write on the node's prior last-update [`VersionedTransition`]
/// so a stale transition cannot clobber a newer one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedVersion {
    /// The node must **not** already exist — the create path for a node the
    /// transition brought into being this commit.
    Absent,
    /// The node's stored last-update VT must equal this value — the update path.
    /// A mismatch means another transition advanced the node first (conflict).
    Vt(VersionedTransition),
}

/// One dirty node to persist, paired with its CAS precondition (Requirement 9.3,
/// 9.4). `node` already carries the committing VT stamp (the pure crate stamped it
/// at [`close_transaction`](tokeira_chasm::NodeTree::close_transaction)); `expected`
/// is the *prior* VT the fence checks against.
#[derive(Debug, Clone)]
pub struct NodeWrite {
    /// The node's encoded path (its key within the execution).
    pub encoded_path: Vec<u8>,
    /// The node to write, already stamped with the committing VT.
    pub node: ChasmNode,
    /// The CAS precondition fencing this write.
    pub expected: ExpectedVersion,
}

/// The result of a fenced node batch or new-execution transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodePersistOutcome {
    /// Every node and current-pointer fence held; the batch was applied atomically.
    Applied,
    /// A node or current-pointer fence failed; nothing was written. The runtime should
    /// reload the execution and re-run the transition (Requirement 9.5).
    Conflict {
        /// Human-readable description of the first failing fence.
        reason: String,
    },
}

/// The authoritative current-run pointer value for one `(namespace_id, archetype_id, business_id)`
/// — the CHASM analog of the workflow `current_execution` row (migration `V003`;
/// `activity-executions-first-class` design Item 1). Resolves a bare-id (empty
/// `run_id`) request to a concrete run. `status` is advisory for scans; the Start
/// path reads the live root for reuse/conflict policy. `vt_epoch` is the run's committing
/// `VersionedTransition` — the optimistic fence for a superseding advance, the analog
/// of v1.32.0's `last_write_version` conditional update on the current-execution row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentRun {
    /// The current run's id.
    pub run_id: String,
    /// The current run's **create** request id — the request id of the Start that
    /// created this run. Immutable for the run's lifetime. Used by the Start path to
    /// (a) idempotently return the existing run when a retried Start carries the same
    /// request id, and (b) populate the `StartRequestId` of the targeted release's
    /// `ActivityExecutionAlreadyStarted` error on a rejected conflicting Start
    /// (the analog of v1.32.0's `currentExecutionInfo.createRequestID`,
    /// `service/history/chasm_engine.go` @ v1.32.0).
    pub request_id: String,
    /// The current run's lifecycle status (live vs terminal — see [`LifecycleState`]).
    /// Advisory: it records the status at the time the pointer was last written, not
    /// maintained on close. The Start path reads the run's live root lifecycle for
    /// the authoritative reuse/conflict decision rather than trusting this field.
    pub status: LifecycleState,
    /// The current run's committing VersionedTransition (the advance fence).
    pub vt_epoch: VersionedTransition,
}

/// Durable proof that legacy pointers have been copied before request admission.
pub const CHASM_CURRENT_EXECUTION_BACKFILL_MARKER: &str = "chasm_current_execution_backfill";

/// A scoped pointer and the execution it addresses. Pointer status is advisory,
/// as on [`CurrentRun`]; callers deciding lifecycle policy must load the root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentExecution {
    /// Namespace, business id and current run id.
    pub key: ExecutionKey,
    /// Root archetype owning this business-id space.
    pub archetype_id: u32,
    /// Persisted pointer value. A replaced run has no create request id here.
    pub current: CurrentRun,
    /// Whether the run has lost its business id to a newer one while it still had work.
    /// The scan lists it until
    /// [`forget_replaced_execution`](ChasmNodeRepository::forget_replaced_execution).
    pub replaced: bool,
}

impl CurrentExecution {
    /// The execution behind a stored row.
    pub(crate) fn from_row(place: CurrentExecutionCursor, mut current: CurrentRun) -> Self {
        let archetype_id = place.archetype_id;
        let of_replaced = place.namespace_of_replaced().map(ToOwned::to_owned);
        let replaced = of_replaced.is_some();
        let (namespace_id, business_id) = match of_replaced {
            Some(namespace_id) => (namespace_id, std::mem::take(&mut current.request_id)),
            None => (place.namespace_id, place.business_id),
        };
        Self {
            key: ExecutionKey::new(namespace_id, business_id, &current.run_id),
            archetype_id,
            current,
            replaced,
        }
    }

    /// Where a scan that has come to this execution goes on.
    pub fn cursor(&self) -> CurrentExecutionCursor {
        if self.replaced {
            CurrentExecutionCursor::of_replaced(&self.key, self.archetype_id)
        } else {
            CurrentExecutionCursor::of_current(&self.key, self.archetype_id)
        }
    }
}

/// Exclusive keyset position for a current-pointer scan. The next page starts
/// strictly after this key, including when the cursor's row no longer exists.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CurrentExecutionCursor {
    /// Namespace owning the pointer. For a replaced run, the one that no namespace has.
    pub namespace_id: String,
    /// Root archetype owning the business-id space.
    pub archetype_id: u32,
    /// Business id within the namespace and archetype. For a replaced run, its namespace
    /// and its run id.
    pub business_id: String,
}

/// A run that a newer one replaces while it still has work keeps a row of its own beside
/// the pointers. The row stands under this namespace. Its business id is the run's
/// namespace and run id, and the column of the create request id holds the business id
/// that the run had.
///
/// So the scan finds the run whatever becomes of the newer one, and the closing and the
/// deletion of either don't touch the other.
///
/// The server makes every namespace id itself, as a random UUID of version 4 or, for
/// `default`, the fixed one, and this is neither. So no caller's business id is ever
/// compared with such a row. As the last of all UUIDs it also puts these rows behind
/// every pointer: a run that is replaced during a scan is still ahead of it.
///
/// Release 0.9.1 looks for a run under this namespace, finds none and goes on
/// (`crates/tokeira-runtime/src/chasm/rebuild.rs @ v0.9.1`). A reserved archetype would
/// have stopped it: it doesn't start while the table names one that it doesn't know
/// (`crates/tokeira-engine/src/chasm_extensions.rs @ v0.9.1`).
pub(crate) const REPLACED_RUNS_NAMESPACE: Uuid = Uuid::max();

impl CurrentExecutionCursor {
    fn of_current(key: &ExecutionKey, archetype_id: u32) -> Self {
        Self {
            namespace_id: key.namespace_id.clone(),
            archetype_id,
            business_id: key.business_id.clone(),
        }
    }

    fn of_replaced(key: &ExecutionKey, archetype_id: u32) -> Self {
        Self {
            namespace_id: REPLACED_RUNS_NAMESPACE.to_string(),
            archetype_id,
            business_id: replaced_place(&key.namespace_id, &key.run_id),
        }
    }

    /// The namespace of the run, if this is the place of a replaced one.
    fn namespace_of_replaced(&self) -> Option<&str> {
        if self.namespace_id != REPLACED_RUNS_NAMESPACE.to_string() {
            return None;
        }
        let (namespace_id, _) = self.business_id.split_once('/')?;
        Some(namespace_id)
    }
}

/// What the row of a replaced run has where a pointer has its business id.
pub(crate) fn replaced_place(namespace_id: &str, run_id: &str) -> String {
    format!("{namespace_id}/{run_id}")
}

/// Whether a run that loses its pointer has to stay in the scan.
pub(crate) fn has_work(root: &NodeMetadata) -> bool {
    root.lifecycle_state == Some(LifecycleState::Running)
}

/// The row of the run that `pointer` named, once a newer one has its business id.
pub(crate) fn replaced_row(pointer: &CurrentRun, business_id: &str) -> CurrentRun {
    CurrentRun {
        run_id: pointer.run_id.clone(),
        request_id: business_id.to_owned(),
        // The scan asks for this status.
        status: LifecycleState::Running,
        vt_epoch: pointer.vt_epoch,
    }
}

/// The durable store for CHASM execution node trees (Requirement 9).
///
/// Implementations persist nodes keyed by `(ExecutionKey, encoded_path)`, support
/// prefix range scans over `encoded_path` within one execution (Requirement 4.4),
/// and fence each write on the node's prior VT (Requirement 9.4).
#[async_trait]
pub trait ChasmNodeRepository: Send + Sync {
    /// Persist the dirty-node batch for one transition atomically, CAS-fenced.
    ///
    /// Applies all writes or none: if any node's [`ExpectedVersion`] does not match
    /// the stored state, returns [`NodePersistOutcome::Conflict`] with no partial
    /// write (Requirement 9.3, 9.5, 9.6).
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome>;

    /// Persist the dirty-node batch for a **new run** and set the
    /// `(namespace_id, archetype_id, business_id)` current-run pointer to it, in one atomic unit
    /// (`activity-executions-first-class` Req 1, 2). The pointer write is
    /// co-transactional with the node batch — the analog of v1.32.0 writing the
    /// `current_executions` row inside the entity-create transaction — so a run's
    /// nodes and its current-run pointer never tear. Node fences behave exactly as in
    /// [`persist_dirty`](Self::persist_dirty); on a node conflict nothing is written
    /// and the pointer is left unchanged. `expected_current` is the pointer read
    /// during policy evaluation (`None` means absent). A mismatch rolls back the entire batch and returns
    /// [`NodePersistOutcome::Conflict`] so the caller reloads and re-evaluates policy.
    ///
    /// If the root of the run that loses the pointer is still running, that run stays in
    /// [`scan_current_executions`](Self::scan_current_executions), in the same atomic
    /// unit. The scan is what finds its work again after a restart.
    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome>;

    /// Persist the close of a run and the run that follows it, in one atomic unit.
    ///
    /// `key`, `batch` and `current` are the next run's, as for
    /// [`persist_new_execution`](Self::persist_new_execution). `close` is the batch of
    /// the run that `closing` names, which has the same namespace and business ID.
    /// `closing` is the pointer that the caller has read. If any fence of either batch
    /// fails, or the pointer isn't `closing` any more, nothing is written.
    ///
    /// A store that can't write the two together keeps this default, which writes
    /// nothing. That is an error and not a conflict, because no repetition helps.
    async fn persist_continuation(
        &self,
        _key: &ExecutionKey,
        _archetype_id: u32,
        _close: Vec<NodeWrite>,
        _batch: Vec<NodeWrite>,
        _current: CurrentRun,
        _closing: CurrentRun,
    ) -> Result<NodePersistOutcome> {
        anyhow::bail!("this store can't write a run's close and its next run together")
    }

    /// Resolve the current run for `(namespace_id, archetype_id, business_id)` — the run a bare-id
    /// (empty `run_id`) request addresses (Req 1). `None` when the id has never had a
    /// run or its run was deleted. Authoritative; never derived from the visibility
    /// projection (a bare-id read is a read-your-write against authoritative state).
    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>>;

    /// Scan scoped pointers with the given advisory status, ordered by namespace,
    /// archetype and business id, and among them the replaced runs that still had work.
    /// `after` is exclusive ([`CurrentExecution::cursor`]); zero limit returns no rows.
    /// Pages observe current state independently, not a snapshot across calls.
    async fn scan_current_executions(
        &self,
        status: LifecycleState,
        after: Option<CurrentExecutionCursor>,
        limit: usize,
    ) -> Result<Vec<CurrentExecution>>;

    /// Take a replaced run out of
    /// [`scan_current_executions`](Self::scan_current_executions). The caller has found
    /// its root closed or gone, and neither ever changes again. Does nothing to a run
    /// that has the pointer, or that isn't listed.
    async fn forget_replaced_execution(&self, key: &ExecutionKey, archetype_id: u32) -> Result<()>;

    /// Count scoped pointers and replaced runs per archetype, in ascending archetype-id
    /// order.
    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>>;

    /// Load every node of an execution, in encoded-path order (a whole-tree range
    /// scan). Empty when the execution does not exist.
    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>>;

    /// Load the subtree rooted at `encoded_prefix` (the node itself and all
    /// descendants) as a single prefix range scan over `encoded_path`
    /// (Requirement 4.4). Pass the empty slice to load the whole execution.
    async fn load_subtree(
        &self,
        key: &ExecutionKey,
        encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>>;

    /// Range-delete the entire node subtree of an execution (Requirement 6.1,
    /// `DeleteExecution`). Idempotent: deleting an absent execution is a no-op.
    ///
    /// With `root`, nothing is deleted unless the root node is at that version. The
    /// caller has published the deletion as newer than that version, and a transition
    /// that committed since would be newer still.
    async fn delete_execution(
        &self,
        key: &ExecutionKey,
        root: Option<VersionedTransition>,
    ) -> Result<NodePersistOutcome>;

    /// Enumerate every execution's **root component node** (the node at the empty
    /// `ROOT_PATH`), in a deterministic `(namespace_id, business_id, run_id)` order.
    ///
    /// This is the read side of the visibility **repair scanner** (Req 10.11): the
    /// scanner rebuilds each execution's visibility snapshot from its persisted root
    /// state and re-applies it iff-newer, so a committed transition can never
    /// permanently lack a projection. Ordered output is required — an unordered scan
    /// is a determinism hazard (`tokeira-runtime/AGENTS.md`).
    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>>;

    /// List a namespace's executions, open and closed and of every archetype, in
    /// `(business_id, run_id)` order: at most `limit` of those after `after`.
    ///
    /// The deletion of a namespace deletes what it finds here. It reads the nodes, not
    /// the pointers, because a pointer names only the latest run of an id. Each page
    /// shows the state of its own moment, so only a pass from the start that finds
    /// nothing shows that the namespace is empty.
    async fn namespace_executions(
        &self,
        namespace_id: &str,
        after: Option<&ExecutionKey>,
        limit: usize,
    ) -> Result<Vec<ExecutionKey>>;
}

/// The answer of a deletion whose fence on the root node failed.
pub(crate) fn root_moved(
    expected: Option<VersionedTransition>,
    stored: Option<VersionedTransition>,
) -> NodePersistOutcome {
    NodePersistOutcome::Conflict {
        reason: format!("root is at {stored:?}, not at {expected:?}, so nothing is deleted"),
    }
}

/// In-memory [`ChasmNodeRepository`] for tests, examples, and the CHASM engine
/// integration suite (spec task 15.1). It realizes the full dirty-only-write, CAS,
/// and prefix-range-scan semantics so behaviour proven here matches the DSQL
/// backend; it is **not** a concurrency or scale reference for a cluster.
///
/// Nodes are held per execution in a `BTreeMap` keyed by encoded path, so range
/// scans follow the [path encoder](tokeira_chasm::PathEncoder) sort contract.
#[derive(Debug, Default)]
pub struct InMemoryChasmNodeStore {
    // `ExecutionKey` is `Hash`/`Eq` but not `Ord`, so the outer map is a `HashMap`;
    // the inner per-execution map is a `BTreeMap` so encoded-path range scans are
    // contiguous and ordered.
    executions: Mutex<HashMap<ExecutionKey, BTreeMap<Vec<u8>, ChasmNode>>>,
    // Every path needing both locks acquires executions before pointers. Acquire
    // both before changing either so a failed lock/fence cannot partially commit.
    pointers: Mutex<InMemoryPointers>,
}

#[derive(Debug, Default)]
struct InMemoryPointers {
    current: BTreeMap<CurrentExecutionCursor, CurrentRun>,
}

impl InMemoryPointers {
    fn resolve<'a>(
        &'a self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Option<&'a CurrentRun> {
        let cursor = CurrentExecutionCursor {
            namespace_id: namespace_id.to_owned(),
            archetype_id,
            business_id: business_id.to_owned(),
        };
        self.current.get(&cursor)
    }
}

impl InMemoryChasmNodeStore {
    /// Construct an empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

/// Check every node fence, then apply the batch to `tree`, all-or-nothing
/// (Requirement 9.6). Returns `Some(reason)` on the first failed fence (no write),
/// `None` once the whole batch is applied. Shared by `persist_dirty` and
/// `persist_new_execution` so both have one fence-then-apply implementation.
fn check_and_apply_node_batch(
    tree: &mut BTreeMap<Vec<u8>, ChasmNode>,
    batch: Vec<NodeWrite>,
) -> Option<String> {
    let failed = failed_fence(tree, &batch);
    if failed.is_none() {
        apply_node_batch(tree, batch);
    }
    failed
}

/// The first fence of `batch` that `tree` doesn't meet.
fn failed_fence(tree: &BTreeMap<Vec<u8>, ChasmNode>, batch: &[NodeWrite]) -> Option<String> {
    for write in batch {
        match write.expected {
            ExpectedVersion::Absent => {
                if tree.contains_key(&write.encoded_path) {
                    return Some(format!(
                        "node at {:?} expected absent but already exists",
                        write.encoded_path
                    ));
                }
            }
            ExpectedVersion::Vt(expected) => match tree.get(&write.encoded_path) {
                Some(existing) if existing.metadata.versioned_transition == expected => {}
                Some(existing) => {
                    return Some(format!(
                        "node at {:?} VT {:?} does not match expected {expected:?}",
                        write.encoded_path, existing.metadata.versioned_transition
                    ));
                }
                None => {
                    return Some(format!(
                        "node at {:?} expected VT {expected:?} but is absent",
                        write.encoded_path
                    ));
                }
            },
        }
    }
    None
}

fn apply_node_batch(tree: &mut BTreeMap<Vec<u8>, ChasmNode>, batch: Vec<NodeWrite>) {
    tree.extend(
        batch
            .into_iter()
            .map(|write| (write.encoded_path, write.node)),
    );
}

#[async_trait]
impl ChasmNodeRepository for InMemoryChasmNodeStore {
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome> {
        let mut executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        let tree = executions.entry(key.clone()).or_default();
        Ok(match check_and_apply_node_batch(tree, batch) {
            Some(reason) => NodePersistOutcome::Conflict { reason },
            None => NodePersistOutcome::Applied,
        })
    }

    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome> {
        let mut executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        let mut pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        // The same locks cover lookup, node writes and pointer advance. Checking
        // before creating the tree prevents a losing start from leaving any nodes.
        if pointers.resolve(&key.namespace_id, archetype_id, &key.business_id)
            != expected_current.as_ref()
        {
            return Ok(NodePersistOutcome::Conflict {
                reason: "current-run pointer changed during start admission".into(),
            });
        }
        let replaced = expected_current.and_then(|pointer| {
            let old = ExecutionKey::new(&key.namespace_id, &key.business_id, &pointer.run_id);
            let root = executions.get(&old)?.get(b"".as_slice())?;
            has_work(&root.metadata).then(|| {
                let place = CurrentExecutionCursor::of_replaced(&old, archetype_id);
                (place, replaced_row(&pointer, &key.business_id))
            })
        });
        let tree = executions.entry(key.clone()).or_default();
        if let Some(reason) = check_and_apply_node_batch(tree, batch) {
            return Ok(NodePersistOutcome::Conflict { reason });
        }
        pointers.current.extend(replaced);
        let place = CurrentExecutionCursor::of_current(key, archetype_id);
        pointers.current.insert(place, current);
        Ok(NodePersistOutcome::Applied)
    }

    async fn persist_continuation(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        close: Vec<NodeWrite>,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        closing: CurrentRun,
    ) -> Result<NodePersistOutcome> {
        let mut executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        let mut pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        let closed = ExecutionKey::new(&key.namespace_id, &key.business_id, &closing.run_id);
        anyhow::ensure!(closed != *key, "a run can't follow itself");
        if pointers.resolve(&key.namespace_id, archetype_id, &key.business_id) != Some(&closing) {
            return Ok(NodePersistOutcome::Conflict {
                reason: "current-run pointer changed before the close".into(),
            });
        }
        // Both batches are checked before either is applied, so a conflict on one
        // leaves the other's run as it was.
        let missing = BTreeMap::new();
        for (key, batch) in [(&closed, &close), (key, &batch)] {
            let tree = executions.get(key).unwrap_or(&missing);
            if let Some(reason) = failed_fence(tree, batch) {
                return Ok(NodePersistOutcome::Conflict { reason });
            }
        }
        let tree = executions.entry(closed.clone()).or_default();
        apply_node_batch(tree, close);
        // A closed run can still owe work to others, and then its lifecycle says that
        // it runs. The scan has to find it although it has lost its pointer.
        if tree
            .get(b"".as_slice())
            .is_some_and(|root| has_work(&root.metadata))
        {
            let place = CurrentExecutionCursor::of_replaced(&closed, archetype_id);
            let row = replaced_row(&closing, &key.business_id);
            pointers.current.insert(place, row);
        }
        apply_node_batch(executions.entry(key.clone()).or_default(), batch);
        let place = CurrentExecutionCursor::of_current(key, archetype_id);
        pointers.current.insert(place, current);
        Ok(NodePersistOutcome::Applied)
    }

    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        let pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        Ok(pointers
            .resolve(namespace_id, archetype_id, business_id)
            .cloned())
    }

    async fn scan_current_executions(
        &self,
        status: LifecycleState,
        after: Option<CurrentExecutionCursor>,
        limit: usize,
    ) -> Result<Vec<CurrentExecution>> {
        let pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        Ok(pointers
            .current
            .iter()
            .filter(|(key, current)| {
                after.as_ref().is_none_or(|after| *key > after) && current.status == status
            })
            .take(limit)
            .map(|(place, current)| CurrentExecution::from_row(place.clone(), current.clone()))
            .collect())
    }

    async fn forget_replaced_execution(&self, key: &ExecutionKey, archetype_id: u32) -> Result<()> {
        let mut pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        let place = CurrentExecutionCursor::of_replaced(key, archetype_id);
        pointers.current.remove(&place);
        Ok(())
    }

    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>> {
        let pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        let mut counts = BTreeMap::new();
        for key in pointers.current.keys() {
            *counts.entry(key.archetype_id).or_insert(0) += 1;
        }
        Ok(counts.into_iter().collect())
    }

    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        Ok(executions
            .get(key)
            .map(|tree| tree.iter().map(|(p, n)| (p.clone(), n.clone())).collect())
            .unwrap_or_default())
    }

    async fn load_subtree(
        &self,
        key: &ExecutionKey,
        encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let end = tokeira_chasm::path::subtree_range_end(encoded_prefix);
        let executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        Ok(executions
            .get(key)
            .map(|tree| {
                tree.range(encoded_prefix.to_vec()..end)
                    .map(|(p, n)| (p.clone(), n.clone()))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn delete_execution(
        &self,
        key: &ExecutionKey,
        root: Option<VersionedTransition>,
    ) -> Result<NodePersistOutcome> {
        let mut executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        let mut pointers = self
            .pointers
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm pointer store mutex poisoned"))?;
        let stored = executions
            .get(key)
            .and_then(|tree| tree.get(b"".as_slice()))
            .map(|node| node.metadata.versioned_transition);
        if root.is_some() && stored != root {
            return Ok(root_moved(root, stored));
        }
        executions.remove(key);
        // A delete has no archetype argument: the full run key identifies its
        // pointer, or its row if a newer run has that. The rows of other runs and
        // archetypes remain untouched.
        pointers.current.retain(|cursor, current| {
            let pointer = CurrentExecutionCursor::of_current(key, cursor.archetype_id);
            let replaced = CurrentExecutionCursor::of_replaced(key, cursor.archetype_id);
            (*cursor != pointer && *cursor != replaced) || current.run_id != key.run_id
        });
        Ok(NodePersistOutcome::Applied)
    }

    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>> {
        let executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        // The root component node is at the empty `ROOT_PATH` (b""), the minimum
        // encoded path; the inner `BTreeMap`'s first entry.
        let mut out: Vec<(ExecutionKey, ChasmNode)> = executions
            .iter()
            .filter_map(|(key, tree)| {
                tree.get(b"".as_slice())
                    .map(|node| (key.clone(), node.clone()))
            })
            .collect();
        // `ExecutionKey` is not `Ord`; sort by its fields for deterministic output
        // (the scanner must not emit in `HashMap` order — `AGENTS.md` determinism).
        out.sort_by(|(a, _), (b, _)| {
            (&a.namespace_id, &a.business_id, &a.run_id).cmp(&(
                &b.namespace_id,
                &b.business_id,
                &b.run_id,
            ))
        });
        Ok(out)
    }

    async fn namespace_executions(
        &self,
        namespace_id: &str,
        after: Option<&ExecutionKey>,
        limit: usize,
    ) -> Result<Vec<ExecutionKey>> {
        let executions = self
            .executions
            .lock()
            .map_err(|_| anyhow::anyhow!("chasm node store mutex poisoned"))?;
        let place = |key: &ExecutionKey| (key.business_id.clone(), key.run_id.clone());
        let after = after.map(place);
        let mut listed: Vec<ExecutionKey> = executions
            .iter()
            .filter(|(key, tree)| {
                key.namespace_id == namespace_id
                    && tree.contains_key(b"".as_slice())
                    && after.as_ref().is_none_or(|after| place(key) > *after)
            })
            .map(|(key, _)| key.clone())
            .collect();
        listed.sort_by_key(place);
        listed.truncate(limit);
        Ok(listed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokeira_chasm::{ChasmNode, NodeMetadata, NodeTree, RetainAllValidator};

    fn key() -> ExecutionKey {
        ExecutionKey::new("ns", "wf-1", "run-1")
    }

    fn vt(failover: i64, count: i64) -> VersionedTransition {
        VersionedTransition::new(failover, count)
    }

    // Build a one-transition dirty batch from a node tree, capturing the prior-VT
    // fences the engine would supply (Absent for created nodes here).
    fn first_commit_batch() -> (ExecutionKey, Vec<NodeWrite>) {
        let mut tree = NodeTree::new();
        tree.create_node(
            b"$state".to_vec(),
            7,
            Some(tokeira_chasm::LifecycleState::Running),
            Some(vec![1]),
        )
        .expect("create");
        let result = tree
            .close_transaction(vt(1, 1), &RetainAllValidator)
            .expect("close");
        let batch = result
            .dirty_nodes
            .into_iter()
            .map(|(encoded_path, node)| NodeWrite {
                encoded_path,
                node,
                expected: ExpectedVersion::Absent,
            })
            .collect();
        (key(), batch)
    }

    #[tokio::test]
    async fn persist_then_load_round_trips() {
        let store = InMemoryChasmNodeStore::new();
        let (key, batch) = first_commit_batch();
        assert_eq!(
            store.persist_dirty(&key, batch).await.unwrap(),
            NodePersistOutcome::Applied
        );
        let loaded = store.load_execution(&key).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].0, b"$state".to_vec());
        assert_eq!(loaded[0].1.metadata.versioned_transition, vt(1, 1));
    }

    #[tokio::test]
    async fn create_fence_rejects_existing_node() {
        let store = InMemoryChasmNodeStore::new();
        let (key, batch) = first_commit_batch();
        store.persist_dirty(&key, batch.clone()).await.unwrap();
        // Re-applying the same Absent-fenced create must conflict.
        let outcome = store.persist_dirty(&key, batch).await.unwrap();
        assert!(matches!(outcome, NodePersistOutcome::Conflict { .. }));
    }

    #[tokio::test]
    async fn cas_fence_rejects_stale_update() {
        let store = InMemoryChasmNodeStore::new();
        let (key, batch) = first_commit_batch();
        store.persist_dirty(&key, batch).await.unwrap();

        // An update fenced on the wrong prior VT is rejected with no write.
        let stale = vec![NodeWrite {
            encoded_path: b"$state".to_vec(),
            node: ChasmNode {
                metadata: NodeMetadata::new(7, None, vt(1, 2)),
                data: Some(vec![9]),
            },
            expected: ExpectedVersion::Vt(vt(9, 9)),
        }];
        assert!(matches!(
            store.persist_dirty(&key, stale).await.unwrap(),
            NodePersistOutcome::Conflict { .. }
        ));
        // The original node is untouched.
        let loaded = store.load_execution(&key).await.unwrap();
        assert_eq!(loaded[0].1.data, Some(vec![1]));
    }

    #[tokio::test]
    async fn batch_is_all_or_nothing() {
        let store = InMemoryChasmNodeStore::new();
        let key = key();
        // First node would succeed (Absent), second fails (Absent but we pre-seed).
        store
            .persist_dirty(
                &key,
                vec![NodeWrite {
                    encoded_path: b"$existing".to_vec(),
                    node: ChasmNode {
                        metadata: NodeMetadata::new(1, None, vt(1, 1)),
                        data: None,
                    },
                    expected: ExpectedVersion::Absent,
                }],
            )
            .await
            .unwrap();

        let mixed = vec![
            NodeWrite {
                encoded_path: b"$new".to_vec(),
                node: ChasmNode {
                    metadata: NodeMetadata::new(1, None, vt(1, 2)),
                    data: None,
                },
                expected: ExpectedVersion::Absent,
            },
            NodeWrite {
                encoded_path: b"$existing".to_vec(),
                node: ChasmNode {
                    metadata: NodeMetadata::new(1, None, vt(1, 2)),
                    data: None,
                },
                expected: ExpectedVersion::Absent, // conflicts: already exists
            },
        ];
        assert!(matches!(
            store.persist_dirty(&key, mixed).await.unwrap(),
            NodePersistOutcome::Conflict { .. }
        ));
        // The would-be-first write ($new) must NOT have landed.
        assert!(store.load_subtree(&key, b"$new").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn subtree_scan_returns_only_descendants() {
        let store = InMemoryChasmNodeStore::new();
        let key = key();
        let nodes = [
            b"$state".to_vec(),
            b"$attempts".to_vec(),
            b"$attempts#0001".to_vec(),
            b"$attempts#0002".to_vec(),
        ];
        let batch = nodes
            .iter()
            .map(|p| NodeWrite {
                encoded_path: p.clone(),
                node: ChasmNode {
                    metadata: NodeMetadata::new(1, None, vt(1, 1)),
                    data: None,
                },
                expected: ExpectedVersion::Absent,
            })
            .collect();
        store.persist_dirty(&key, batch).await.unwrap();

        let subtree: Vec<Vec<u8>> = store
            .load_subtree(&key, b"$attempts")
            .await
            .unwrap()
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        assert_eq!(
            subtree,
            vec![
                b"$attempts".to_vec(),
                b"$attempts#0001".to_vec(),
                b"$attempts#0002".to_vec()
            ]
        );
    }

    #[tokio::test]
    async fn delete_removes_the_execution() {
        let store = InMemoryChasmNodeStore::new();
        let (key, batch) = first_commit_batch();
        store.persist_dirty(&key, batch).await.unwrap();
        store.delete_execution(&key, None).await.unwrap();
        assert!(store.load_execution(&key).await.unwrap().is_empty());
    }
}

#[cfg(test)]
pub(crate) mod pointer_tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use tokeira_chasm::{BusinessIdConflictPolicy, BusinessIdReusePolicy, NodeMetadata};
    use uuid::Uuid;

    #[derive(Debug, Clone)]
    pub(crate) struct Scenario {
        pub(crate) archetypes: [u32; 2],
        pub(crate) legacy: Vec<Option<LifecycleState>>,
        starts: Vec<Start>,
        batch: usize,
    }

    #[derive(Debug, Clone)]
    struct Start {
        second: bool,
        business: usize,
        request: String,
        reuse: u8,
        conflict: u8,
        close: Option<LifecycleState>,
    }

    fn lifecycle() -> impl Strategy<Value = LifecycleState> {
        prop_oneof![
            Just(LifecycleState::Running),
            Just(LifecycleState::Completed),
            Just(LifecycleState::Failed)
        ]
    }

    pub(crate) fn scenarios() -> impl Strategy<Value = Scenario> {
        scenario_strategy(6, 32)
    }

    #[cfg(feature = "dsql")]
    pub(crate) fn dsql_scenarios() -> impl Strategy<Value = Scenario> {
        // Keep 100 real-database cases within the integration test time budget;
        // the same model covers all policies with short traces.
        scenario_strategy(3, 6)
    }

    fn scenario_strategy(businesses: usize, steps: usize) -> impl Strategy<Value = Scenario> {
        (
            any::<u32>(),
            1_u32..=u32::MAX,
            prop::collection::vec(prop::option::of(lifecycle()), 1..businesses),
            prop::collection::vec(
                (
                    any::<bool>(),
                    0_usize..5,
                    "[a-c]{0,2}",
                    0_u8..3,
                    0_u8..3,
                    prop::option::of(lifecycle()),
                ),
                1..steps,
            ),
            1usize..4,
        )
            .prop_map(|(first, mask, legacy, starts, batch)| Scenario {
                batch,
                archetypes: [first, first ^ mask],
                legacy,
                starts: starts
                    .into_iter()
                    .map(
                        |(second, business, request, reuse, conflict, close)| Start {
                            second,
                            business,
                            request,
                            reuse,
                            conflict,
                            close,
                        },
                    )
                    .collect(),
            })
    }

    pub(crate) fn root(archetype: u32, status: LifecycleState, count: i64) -> NodeWrite {
        NodeWrite {
            encoded_path: Vec::new(),
            node: ChasmNode {
                metadata: NodeMetadata::new(
                    archetype,
                    Some(status),
                    VersionedTransition::new(1, count),
                ),
                data: Some(vec![42]),
            },
            expected: ExpectedVersion::Absent,
        }
    }

    pub(crate) fn current(run_id: String, request_id: &str, status: LifecycleState) -> CurrentRun {
        CurrentRun {
            run_id,
            request_id: request_id.to_owned(),
            status,
            vt_epoch: VersionedTransition::new(1, 1),
        }
    }

    #[cfg(feature = "dsql")]
    pub(crate) fn legacy_rows(
        scenario: &Scenario,
        namespace: &str,
    ) -> Vec<(ExecutionKey, CurrentRun)> {
        scenario
            .legacy
            .iter()
            .enumerate()
            .filter_map(|(index, status)| {
                status.map(|status| {
                    let run_id = Uuid::from_u128(index as u128 + 1).to_string();
                    let key = ExecutionKey::new(namespace, format!("business-{index}"), &run_id);
                    (key, current(run_id, "a", status))
                })
            })
            .collect()
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Outcome {
        Created,
        Existing(String),
        Rejected(String),
        Unsupported,
    }

    // Policy is deliberately a test-side adapter: storage owns identity, never
    // lifecycle semantics. The table model below is independent of repository reads.
    async fn start(
        repo: &dyn ChasmNodeRepository,
        key: &ExecutionKey,
        archetype: u32,
        request: &str,
        reuse: u8,
        conflict: u8,
    ) -> Result<Outcome> {
        let expected_current = repo
            .current_run(&key.namespace_id, archetype, &key.business_id)
            .await?;
        if let Some(pointer) = expected_current.as_ref() {
            let existing = ExecutionKey::new(&key.namespace_id, &key.business_id, &pointer.run_id);
            let nodes = repo.load_execution(&existing).await?;
            let node = &nodes
                .iter()
                .find(|(path, _)| path.is_empty())
                .expect("current root")
                .1;
            anyhow::ensure!(
                node.metadata.component_type_id == archetype,
                "cross-archetype root"
            );
            if !request.is_empty() && pointer.request_id == request {
                return Ok(Outcome::Existing(pointer.run_id.clone()));
            }
            let reuse = [
                BusinessIdReusePolicy::AllowDuplicate,
                BusinessIdReusePolicy::AllowDuplicateFailedOnly,
                BusinessIdReusePolicy::RejectDuplicate,
            ][usize::from(reuse)];
            let conflict = [
                BusinessIdConflictPolicy::Fail,
                BusinessIdConflictPolicy::UseExisting,
                BusinessIdConflictPolicy::TerminateExisting,
            ][usize::from(conflict)];
            if node.metadata.lifecycle_state == Some(LifecycleState::Running) {
                return Ok(match conflict {
                    BusinessIdConflictPolicy::Fail => Outcome::Rejected(pointer.run_id.clone()),
                    BusinessIdConflictPolicy::UseExisting => {
                        Outcome::Existing(pointer.run_id.clone())
                    }
                    BusinessIdConflictPolicy::TerminateExisting => Outcome::Unsupported,
                });
            }
            if reuse == BusinessIdReusePolicy::RejectDuplicate
                || (reuse == BusinessIdReusePolicy::AllowDuplicateFailedOnly
                    && node.metadata.lifecycle_state == Some(LifecycleState::Completed))
            {
                return Ok(Outcome::Rejected(pointer.run_id.clone()));
            }
        }
        let pointer = current(key.run_id.clone(), request, LifecycleState::Running);
        anyhow::ensure!(
            repo.persist_new_execution(
                key,
                archetype,
                vec![root(archetype, LifecycleState::Running, 1)],
                pointer,
                expected_current,
            )
            .await?
                == NodePersistOutcome::Applied,
            "start fence"
        );
        Ok(Outcome::Created)
    }

    pub(crate) async fn exercise(
        repo: &dyn ChasmNodeRepository,
        scenario: &Scenario,
        namespace: &str,
    ) -> Result<()> {
        let mut model: BTreeMap<(u32, String), (CurrentRun, LifecycleState)> = BTreeMap::new();
        for step in 0..=scenario.starts.len() {
            for archetype in scenario.archetypes {
                for business in 0..scenario.legacy.len() {
                    let business = format!("business-{business}");
                    let expected = model
                        .get(&(archetype, business.clone()))
                        .map(|(pointer, _)| pointer.clone());
                    anyhow::ensure!(
                        repo.current_run(namespace, archetype, &business).await? == expected,
                        "pointer mismatch at step {step}, archetype {archetype}, business {business}"
                    );
                }
            }
            let Some(Start {
                second,
                business,
                request,
                reuse,
                conflict,
                close,
            }) = scenario.starts.get(step)
            else {
                break;
            };
            let archetype = scenario.archetypes[usize::from(*second)];
            let business = format!("business-{}", business % scenario.legacy.len());
            let key = ExecutionKey::new(
                namespace,
                &business,
                Uuid::from_u128(step as u128 + 100).to_string(),
            );
            // service/history/chasm_engine.go @ v1.32.0: request-id idempotence
            // precedes the live-conflict / terminal-reuse matrix.
            let expected = match model.get(&(archetype, business.clone())) {
                None => Outcome::Created,
                Some((pointer, _)) if !request.is_empty() && request == &pointer.request_id => {
                    Outcome::Existing(pointer.run_id.clone())
                }
                Some((pointer, LifecycleState::Running)) => match conflict {
                    0 => Outcome::Rejected(pointer.run_id.clone()),
                    1 => Outcome::Existing(pointer.run_id.clone()),
                    _ => Outcome::Unsupported,
                },
                Some((pointer, state)) => match (reuse, state) {
                    (0, _) | (1, LifecycleState::Failed) => Outcome::Created,
                    _ => Outcome::Rejected(pointer.run_id.clone()),
                },
            };
            let outcome = start(repo, &key, archetype, request, *reuse, *conflict).await?;
            anyhow::ensure!(
                outcome == expected,
                "outcome mismatch at step {step}: {outcome:?} != {expected:?}"
            );
            if outcome == Outcome::Created {
                model.insert(
                    (archetype, business.clone()),
                    (
                        current(key.run_id.clone(), request, LifecycleState::Running),
                        LifecycleState::Running,
                    ),
                );
            }
            if let (Some(status), Some((pointer, lifecycle))) =
                (close, model.get_mut(&(archetype, business)))
            {
                let current_key = ExecutionKey::new(namespace, &key.business_id, &pointer.run_id);
                let nodes = repo.load_execution(&current_key).await?;
                let prior = nodes[0].1.metadata.versioned_transition;
                let mut write = root(archetype, *status, prior.transition_count + 1);
                write.expected = ExpectedVersion::Vt(prior);
                anyhow::ensure!(
                    repo.persist_dirty(&current_key, vec![write]).await?
                        == NodePersistOutcome::Applied,
                    "close fence"
                );
                *lifecycle = *status;
            }
        }
        let scanned = repo
            .scan_current_executions(LifecycleState::Running, None, usize::MAX / 2)
            .await?;
        let expected_running = model
            .values()
            .filter(|(pointer, _)| pointer.status == LifecycleState::Running)
            .count();
        anyhow::ensure!(scanned.len() == expected_running, "scan status mismatch");
        let mut after = None;
        let mut paged = Vec::new();
        loop {
            let page = repo
                .scan_current_executions(LifecycleState::Running, after, scenario.batch)
                .await?;
            let Some(last) = page.last() else { break };
            after = Some(last.cursor());
            paged.extend(page);
            anyhow::ensure!(
                paged.len() <= model.len(),
                "keyset cursor failed to advance"
            );
        }
        anyhow::ensure!(
            paged == scanned,
            "keyset scan skipped or repeated a pointer"
        );
        let mut counts = BTreeMap::new();
        for (archetype, _) in model.keys() {
            *counts.entry(*archetype).or_insert(0_u64) += 1;
        }
        anyhow::ensure!(
            repo.distinct_archetypes().await? == counts.into_iter().collect::<Vec<_>>(),
            "archetype counts mismatch"
        );
        Ok(())
    }

    // Feature: chasm-extension-archetypes, Property 8: archetype-scoped business ids
    // Interleaving archetypes preserves independent single-archetype outcomes.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn archetype_scoped_business_ids(scenario in scenarios()) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let store = InMemoryChasmNodeStore::new();
                let namespace = Uuid::new_v4().to_string();
                exercise(&store, &scenario, &namespace).await.unwrap();
            });
        }
    }

    pub(crate) async fn exercise_pointer_fence(
        repo: &dyn ChasmNodeRepository,
        namespace: &str,
    ) -> Result<()> {
        let first = ExecutionKey::new(namespace, "racing-start", Uuid::new_v4().to_string());
        let second = ExecutionKey::new(namespace, "racing-start", Uuid::new_v4().to_string());
        let pointer =
            |key: &ExecutionKey| current(key.run_id.clone(), "request", LifecycleState::Running);
        let (first_result, second_result) = tokio::join!(
            repo.persist_new_execution(
                &first,
                7,
                vec![root(7, LifecycleState::Running, 1)],
                pointer(&first),
                None
            ),
            repo.persist_new_execution(
                &second,
                7,
                vec![root(7, LifecycleState::Running, 1)],
                pointer(&second),
                None
            ),
        );
        let (winner, loser) = match (first_result?, second_result?) {
            (NodePersistOutcome::Applied, NodePersistOutcome::Conflict { .. }) => (&first, &second),
            (NodePersistOutcome::Conflict { .. }, NodePersistOutcome::Applied) => (&second, &first),
            results => anyhow::bail!("exactly one racing start must win: {results:?}"),
        };
        assert_eq!(
            repo.current_run(namespace, 7, "racing-start").await?,
            Some(pointer(winner))
        );
        assert_eq!(repo.load_execution(winner).await?.len(), 1);
        assert!(repo.load_execution(loser).await?.is_empty());

        let mut wrong_epoch = pointer(winner);
        wrong_epoch.vt_epoch.transition_count += 1;
        assert!(matches!(
            repo.persist_new_execution(
                loser,
                7,
                vec![root(7, LifecycleState::Running, 1)],
                pointer(loser),
                Some(wrong_epoch)
            )
            .await?,
            NodePersistOutcome::Conflict { .. }
        ));
        assert!(repo.load_execution(loser).await?.is_empty());
        let successor = ExecutionKey::new(namespace, "racing-start", Uuid::new_v4().to_string());
        assert_eq!(
            repo.persist_new_execution(
                &successor,
                7,
                vec![root(7, LifecycleState::Running, 1)],
                pointer(&successor),
                Some(pointer(winner))
            )
            .await?,
            NodePersistOutcome::Applied
        );
        assert!(matches!(
            repo.persist_new_execution(
                loser,
                7,
                vec![root(7, LifecycleState::Running, 1)],
                pointer(loser),
                Some(pointer(winner))
            )
            .await?,
            NodePersistOutcome::Conflict { .. }
        ));
        assert!(repo.load_execution(loser).await?.is_empty());
        assert_eq!(
            repo.current_run(namespace, 7, "racing-start").await?,
            Some(pointer(&successor))
        );
        for key in [first, second, successor] {
            repo.delete_execution(&key, None).await?;
        }
        Ok(())
    }

    /// Run by the in-memory test below and by the DSQL repository's.
    pub(crate) async fn a_deletion_is_fenced_on_the_root(
        repo: &dyn ChasmNodeRepository,
        namespace: &str,
    ) -> Result<()> {
        let key = ExecutionKey::new(namespace, "deleted", uuid::Uuid::new_v4().to_string());
        let pointer = current(key.run_id.clone(), "start", LifecycleState::Running);
        let nodes = vec![root(7, LifecycleState::Running, 1)];
        repo.persist_new_execution(&key, 7, nodes, pointer.clone(), None)
            .await?;
        let stored = repo.load_execution(&key).await?;
        let at = stored[0].1.metadata.versioned_transition;
        let later =
            VersionedTransition::new(at.namespace_failover_version, at.transition_count + 1);

        let refused = repo.delete_execution(&key, Some(later)).await?;
        assert!(matches!(refused, NodePersistOutcome::Conflict { .. }));
        assert_eq!(repo.load_execution(&key).await?, stored);
        let current_run = repo.current_run(namespace, 7, "deleted").await?;
        assert_eq!(current_run, Some(pointer));

        let deleted = repo.delete_execution(&key, Some(at)).await?;
        assert_eq!(deleted, NodePersistOutcome::Applied);
        assert!(repo.load_execution(&key).await?.is_empty());
        assert_eq!(repo.current_run(namespace, 7, "deleted").await?, None);
        // Something else has deleted it in between.
        let gone = repo.delete_execution(&key, Some(at)).await?;
        assert!(matches!(gone, NodePersistOutcome::Conflict { .. }));
        assert_eq!(
            repo.delete_execution(&key, None).await?,
            NodePersistOutcome::Applied
        );
        Ok(())
    }

    /// Run by the in-memory test below and by the DSQL repository's.
    pub(crate) async fn a_namespace_lists_its_executions_page_by_page(
        repo: &dyn ChasmNodeRepository,
        namespace: &str,
    ) -> Result<()> {
        let neighbour = Uuid::new_v4().to_string();
        // Two archetypes with one id, and an id with a closed run and the run after it.
        let starts = [
            (namespace, 7, "listed-a", LifecycleState::Running),
            (namespace, 8, "listed-a", LifecycleState::Running),
            (namespace, 7, "listed-b", LifecycleState::Completed),
            (namespace, 7, "listed-b", LifecycleState::Running),
            (neighbour.as_str(), 7, "listed-a", LifecycleState::Running),
        ];
        let mut keys = Vec::new();
        for (namespace, archetype, id, status) in starts {
            let key = ExecutionKey::new(namespace, id, Uuid::new_v4().to_string());
            let replaces = repo.current_run(namespace, archetype, id).await?;
            let pointer = current(key.run_id.clone(), "start", status);
            let nodes = vec![root(archetype, status, 1)];
            let started = repo
                .persist_new_execution(&key, archetype, nodes, pointer, replaces)
                .await?;
            assert_eq!(started, NodePersistOutcome::Applied);
            keys.push(key);
        }
        let others = keys.split_off(4);
        keys.sort_by_key(|key| (key.business_id.clone(), key.run_id.clone()));

        assert_eq!(repo.namespace_executions(namespace, None, 100).await?, keys);
        assert!(
            repo.namespace_executions(namespace, None, 0)
                .await?
                .is_empty()
        );
        for limit in [1, 3] {
            let mut listed: Vec<ExecutionKey> = Vec::new();
            loop {
                let page = repo
                    .namespace_executions(namespace, listed.last(), limit)
                    .await?;
                assert!(page.len() <= limit);
                if page.is_empty() {
                    break;
                }
                listed.extend(page);
            }
            assert_eq!(listed, keys);
        }
        for key in keys {
            repo.delete_execution(&key, None).await?;
        }
        let left = repo.namespace_executions(namespace, None, 100).await?;
        assert!(left.is_empty());
        let left = repo.namespace_executions(&neighbour, None, 100).await?;
        assert_eq!(left, others);
        repo.delete_execution(&others[0], None).await?;
        Ok(())
    }

    /// The runs of one namespace in the scan, read with a page of one: the business id,
    /// the run id, and whether a newer run has replaced it.
    async fn listed(
        repo: &dyn ChasmNodeRepository,
        namespace: &str,
    ) -> Result<Vec<(String, String, bool)>> {
        let replaced_runs = REPLACED_RUNS_NAMESPACE.to_string();
        let mut listed = Vec::new();
        for range in [namespace, &replaced_runs] {
            let mut after = CurrentExecutionCursor {
                namespace_id: range.to_owned(),
                archetype_id: 0,
                business_id: String::new(),
            };
            loop {
                let page = repo
                    .scan_current_executions(LifecycleState::Running, Some(after), 1)
                    .await?;
                let Some(row) = page.into_iter().next() else {
                    break;
                };
                after = row.cursor();
                if after.namespace_id != range {
                    break;
                }
                // The database may hold the rows of other tests.
                if row.key.namespace_id == namespace {
                    listed.push((row.key.business_id, row.key.run_id, row.replaced));
                }
            }
        }
        Ok(listed)
    }

    /// Run by the in-memory test below and by the DSQL repository's.
    pub(crate) async fn a_replaced_run_stays_in_the_scan(
        repo: &dyn ChasmNodeRepository,
        namespace: &str,
    ) -> Result<()> {
        let start = async |id: &str, status, replaces: Option<CurrentRun>| -> Result<_> {
            let key = ExecutionKey::new(namespace, id, Uuid::new_v4().to_string());
            let pointer = current(key.run_id.clone(), "request", LifecycleState::Running);
            let nodes = vec![root(7, status, 1)];
            let outcome = repo
                .persist_new_execution(&key, 7, nodes, pointer.clone(), replaces)
                .await?;
            Ok((key, pointer, outcome == NodePersistOutcome::Applied))
        };
        let running = LifecycleState::Running;
        let row =
            |key: &ExecutionKey, replaced| (key.business_id.clone(), key.run_id.clone(), replaced);

        let (first, first_pointer, _) = start("again", running, None).await?;
        let (second, second_pointer, _) = start("again", running, Some(first_pointer)).await?;
        let (third, third_pointer, _) = start("again", running, Some(second_pointer)).await?;
        let mut replaced = vec![row(&first, true), row(&second, true)];
        replaced.sort_by(|left, right| left.1.cmp(&right.1));
        let mut expected = vec![row(&third, false)];
        expected.extend(replaced);
        assert_eq!(listed(repo, namespace).await?, expected);

        // A caller's own id can be the text of such a row, and is an id like any.
        let place = replaced_place(namespace, &first.run_id);
        assert_eq!(repo.current_run(namespace, 7, &place).await?, None);
        let (same_text, pointer, applied) = start(&place, running, None).await?;
        assert!(applied);
        let now = repo.current_run(namespace, 7, &place).await?;
        assert_eq!(now, Some(pointer));
        assert_eq!(listed(repo, namespace).await?.len(), expected.len() + 1);
        repo.delete_execution(&same_text, None).await?;
        let now = repo.current_run(namespace, 7, "again").await?;
        assert_eq!(now, Some(third_pointer));
        assert_eq!(listed(repo, namespace).await?, expected);

        // Each goes with its own run, and by itself only once it is over.
        repo.forget_replaced_execution(&third, 7).await?;
        repo.forget_replaced_execution(&first, 8).await?;
        assert_eq!(listed(repo, namespace).await?, expected);
        repo.delete_execution(&third, None).await?;
        expected.remove(0);
        assert_eq!(listed(repo, namespace).await?, expected);
        repo.forget_replaced_execution(&first, 7).await?;
        assert_eq!(listed(repo, namespace).await?, vec![row(&second, true)]);
        assert_eq!(repo.load_execution(&first).await?.len(), 1);
        repo.delete_execution(&second, None).await?;
        assert_eq!(listed(repo, namespace).await?, vec![]);

        // A run without work leaves nothing behind.
        let (closed, pointer, _) = start("again", LifecycleState::Failed, None).await?;
        let (last, _, _) = start("again", running, Some(pointer)).await?;
        assert_eq!(listed(repo, namespace).await?, vec![row(&last, false)]);
        for key in [last, closed, first] {
            repo.delete_execution(&key, None).await?;
        }
        assert_eq!(listed(repo, namespace).await?, vec![]);
        Ok(())
    }

    /// What 0.9.1 does with the rows, copied from
    /// `crates/tokeira-storage/src/{chasm,dsql/chasm_node}.rs`,
    /// `crates/tokeira-runtime/src/chasm/rebuild.rs` and
    /// `crates/tokeira-engine/src/chasm_extensions.rs` at the tag `v0.9.1`, and never
    /// edited to make a test pass.
    mod at_0_9_1 {
        use super::*;

        type Rows = BTreeMap<CurrentExecutionCursor, CurrentRun>;
        type Nodes = HashMap<ExecutionKey, BTreeMap<Vec<u8>, ChasmNode>>;

        /// `scan_current_executions`, with the key that its caller goes on from.
        fn scan(
            rows: &Rows,
            after: Option<&CurrentExecutionCursor>,
            limit: usize,
        ) -> Vec<(ExecutionKey, CurrentExecutionCursor)> {
            rows.iter()
                .filter(|(key, current)| {
                    after.is_none_or(|after| *key > after)
                        && current.status == LifecycleState::Running
                })
                .take(limit)
                .map(|(key, current)| {
                    let execution =
                        ExecutionKey::new(&key.namespace_id, &key.business_id, &current.run_id);
                    let cursor = CurrentExecutionCursor {
                        namespace_id: execution.namespace_id.clone(),
                        archetype_id: key.archetype_id,
                        business_id: execution.business_id.clone(),
                    };
                    (execution, cursor)
                })
                .collect()
        }

        /// `rebuild_once`: the executions that it serves, and those that it passes over
        /// because it finds no root.
        pub(super) fn rebuild(rows: &Rows, nodes: &Nodes) -> (Vec<ExecutionKey>, usize) {
            let (mut served, mut passed) = (Vec::new(), 0);
            let mut cursor = None;
            loop {
                let page = scan(rows, cursor.as_ref(), 1);
                let Some((_, last)) = page.last() else { break };
                cursor = Some(last.clone());
                for (key, _) in page {
                    let root = nodes.get(&key).and_then(|tree| tree.get(b"".as_slice()));
                    match root.map(|root| root.metadata.lifecycle_state) {
                        Some(state) if state.is_some_and(LifecycleState::is_closed) => {}
                        Some(_) => served.push(key),
                        None => passed += 1,
                    }
                }
            }
            (served, passed)
        }

        /// `check_registered_archetypes` over `distinct_archetypes`: whether it starts.
        pub(super) fn starts(rows: &Rows, registered: &[u32]) -> bool {
            rows.keys()
                .all(|key| registered.contains(&key.archetype_id))
        }

        /// `delete_execution`.
        pub(super) fn delete(rows: &mut Rows, nodes: &mut Nodes, key: &ExecutionKey) {
            nodes.remove(key);
            rows.retain(|cursor, current| {
                cursor.namespace_id != key.namespace_id
                    || cursor.business_id != key.business_id
                    || current.run_id != key.run_id
            });
        }
    }

    /// Release 0.9.1 serves the same store during a rolling upgrade, and after a way back.
    #[tokio::test]
    async fn release_0_9_1_passes_over_the_row_of_a_replaced_run() {
        let store = InMemoryChasmNodeStore::new();
        let namespace = Uuid::new_v4().to_string();
        let mut keys = Vec::new();
        for _ in 0..2 {
            let key = ExecutionKey::new(&namespace, "again", Uuid::new_v4().to_string());
            let pointer = current(key.run_id.clone(), "request", LifecycleState::Running);
            let nodes = vec![root(7, LifecycleState::Running, 1)];
            let replaces = store.current_run(&namespace, 7, "again").await.unwrap();
            store
                .persist_new_execution(&key, 7, nodes, pointer, replaces)
                .await
                .unwrap();
            keys.push(key);
        }
        let [old, new] = &keys[..] else {
            unreachable!()
        };
        {
            let mut executions = store.executions.lock().unwrap();
            let mut pointers = store.pointers.lock().unwrap();
            let before = pointers.current.clone();
            let rebuilt = at_0_9_1::rebuild(&pointers.current, &executions);
            assert_eq!(rebuilt, (vec![new.clone()], 1));
            assert!(at_0_9_1::starts(&pointers.current, &[7]));
            assert_eq!(pointers.current, before);
            at_0_9_1::delete(&mut pointers.current, &mut executions, new);
        }
        // Its deletion of the newer run loses nothing of the older one.
        let row = |key: &ExecutionKey| (key.business_id.clone(), key.run_id.clone(), true);
        assert_eq!(listed(&store, &namespace).await.unwrap(), vec![row(old)]);
        assert_eq!(store.load_execution(old).await.unwrap().len(), 1);
        {
            let mut executions = store.executions.lock().unwrap();
            let mut pointers = store.pointers.lock().unwrap();
            at_0_9_1::delete(&mut pointers.current, &mut executions, old);
        }
        // Its deletion of the older one leaves the row, which the next scan of this
        // release takes away, because there is no root.
        assert_eq!(listed(&store, &namespace).await.unwrap(), vec![row(old)]);
        store.forget_replaced_execution(old, 7).await.unwrap();
        assert_eq!(listed(&store, &namespace).await.unwrap(), vec![]);
    }

    #[derive(Debug, Clone)]
    enum Step {
        /// Start a run with this id, whatever the current one does.
        Start(usize),
        /// Close one of the runs so far, or delete it.
        Close(prop::sample::Index),
        Delete(prop::sample::Index),
        /// Scan as the engine does, and forget what is over.
        Scan,
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        let step = prop_oneof![
            4 => (0_usize..3).prop_map(Step::Start),
            3 => any::<prop::sample::Index>().prop_map(Step::Close),
            2 => any::<prop::sample::Index>().prop_map(Step::Delete),
            2 => Just(Step::Scan),
        ];
        prop::collection::vec(step, 1..40)
    }

    // Feature: v132-standalone-activities, Property 19: The scan finds every run with
    // work left
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn the_scan_finds_every_run_with_work_left(steps in steps(), page in 1_usize..4) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            runtime.block_on(async {
                let store = InMemoryChasmNodeStore::new();
                let namespace = Uuid::new_v4().to_string();
                // Every run that isn't deleted, and whether it has work left.
                let mut runs: Vec<(ExecutionKey, bool)> = Vec::new();
                let works = |runs: &[(ExecutionKey, bool)], run: &String| {
                    runs.iter().any(|(key, open)| *open && key.run_id == *run)
                };
                // What the scan has to list: the latest run of each ID, closed or not,
                // and the earlier runs that lost their ID with work left.
                let mut latest: BTreeMap<String, String> = BTreeMap::new();
                let mut earlier: BTreeSet<String> = BTreeSet::new();
                for step in steps {
                    let scanned = matches!(step, Step::Scan);
                    match step {
                        Step::Start(business) => {
                            let business = format!("business-{business}");
                            let run = Uuid::new_v4().to_string();
                            let key = ExecutionKey::new(&namespace, &business, &run);
                            let replaces =
                                store.current_run(&namespace, 7, &business).await.unwrap();
                            let pointer = current(run.clone(), "", LifecycleState::Running);
                            let nodes = vec![root(7, LifecycleState::Running, 1)];
                            store
                                .persist_new_execution(&key, 7, nodes, pointer, replaces)
                                .await
                                .unwrap();
                            let before = latest.insert(business, run);
                            earlier.extend(before.filter(|before| works(&runs, before)));
                            runs.push((key, true));
                        }
                        Step::Close(index) if !runs.is_empty() => {
                            let (key, open) = index.get_mut(&mut runs);
                            if std::mem::take(open) {
                                let mut close = root(7, LifecycleState::Completed, 2);
                                close.expected =
                                    ExpectedVersion::Vt(VersionedTransition::new(1, 1));
                                store.persist_dirty(key, vec![close]).await.unwrap();
                            }
                        }
                        Step::Delete(index) if !runs.is_empty() => {
                            let (key, _) = runs.remove(index.index(runs.len()));
                            store.delete_execution(&key, None).await.unwrap();
                            latest.retain(|_, run| *run != key.run_id);
                            earlier.remove(&key.run_id);
                        }
                        Step::Close(_) | Step::Delete(_) | Step::Scan => {}
                    }
                    let mut found = Vec::new();
                    let mut after = None;
                    loop {
                        let rows = store
                            .scan_current_executions(LifecycleState::Running, after, page)
                            .await
                            .unwrap();
                        let Some(last) = rows.last() else { break };
                        after = Some(last.cursor());
                        found.extend(rows);
                    }
                    let rows = found.len();
                    let (replaced, pointers): (Vec<_>, Vec<_>) =
                        found.into_iter().partition(|row| row.replaced);
                    let pointers = pointers.into_iter().map(|row| row.key);
                    let pointers: BTreeMap<_, _> =
                        pointers.map(|key| (key.business_id, key.run_id)).collect();
                    assert_eq!(pointers, latest);
                    let kept = replaced.iter().map(|row| row.key.run_id.clone());
                    assert_eq!(kept.collect::<BTreeSet<_>>(), earlier);
                    assert_eq!(rows, latest.len() + earlier.len(), "a run is listed twice");
                    if !scanned {
                        continue;
                    }
                    for row in replaced {
                        if !works(&runs, &row.key.run_id) {
                            store.forget_replaced_execution(&row.key, 7).await.unwrap();
                        }
                    }
                    earlier.retain(|run| works(&runs, run));
                    let left = listed(&store, &namespace).await.unwrap();
                    let left = left.into_iter().filter(|(_, _, replaced)| *replaced);
                    assert_eq!(left.map(|(_, run, _)| run).collect::<BTreeSet<_>>(), earlier);
                }
            });
        }
    }

    #[tokio::test]
    async fn in_memory_scan_keeps_a_replaced_run() {
        let store = InMemoryChasmNodeStore::new();
        a_replaced_run_stays_in_the_scan(&store, "ns")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn in_memory_deletion_is_fenced_on_the_root() {
        let store = InMemoryChasmNodeStore::new();
        a_deletion_is_fenced_on_the_root(&store, "ns")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn in_memory_a_namespace_lists_its_executions_page_by_page() {
        let store = InMemoryChasmNodeStore::new();
        a_namespace_lists_its_executions_page_by_page(&store, "ns")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn concurrent_starts_fence_pointer_and_roll_back_losing_nodes() {
        exercise_pointer_fence(&InMemoryChasmNodeStore::new(), "ns")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pointer_and_nodes_commit_atomically_and_delete_by_run() {
        let store = InMemoryChasmNodeStore::new();
        let old = ExecutionKey::new("ns", "business", "old");
        for (archetype, run) in [(7, "old"), (8, "other"), (7, "new")] {
            let key = ExecutionKey::new("ns", "business", run);
            let pointer = current(run.into(), run, LifecycleState::Running);
            assert_eq!(
                store
                    .persist_new_execution(
                        &key,
                        archetype,
                        vec![root(archetype, LifecycleState::Running, 1)],
                        pointer,
                        store
                            .current_run("ns", archetype, "business")
                            .await
                            .unwrap(),
                    )
                    .await
                    .unwrap(),
                NodePersistOutcome::Applied
            );
        }
        let invalid = current("bad".into(), "bad", LifecycleState::Completed);
        assert!(matches!(
            store
                .persist_new_execution(
                    &old,
                    7,
                    vec![root(7, LifecycleState::Completed, 1)],
                    invalid,
                    store.current_run("ns", 7, "business").await.unwrap(),
                )
                .await
                .unwrap(),
            NodePersistOutcome::Conflict { .. }
        ));
        store.delete_execution(&old, None).await.unwrap();
        assert_eq!(
            store
                .current_run("ns", 7, "business")
                .await
                .unwrap()
                .unwrap()
                .run_id,
            "new"
        );
        store
            .delete_execution(&ExecutionKey::new("ns", "business", "new"), None)
            .await
            .unwrap();
        assert_eq!(store.current_run("ns", 7, "business").await.unwrap(), None);
        assert_eq!(
            store
                .current_run("ns", 8, "business")
                .await
                .unwrap()
                .unwrap()
                .run_id,
            "other"
        );
        assert!(
            store
                .scan_current_executions(LifecycleState::Running, None, 0)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// The keys of a run and of the one that follows it. The first one is stored.
    async fn a_run_and_its_next(store: &InMemoryChasmNodeStore) -> [ExecutionKey; 2] {
        let [first, next] = ["first", "next"].map(|run| ExecutionKey::new("ns", "chain", run));
        let pointer = current("first".into(), "request", LifecycleState::Running);
        let nodes = vec![root(7, LifecycleState::Running, 1)];
        store
            .persist_new_execution(&first, 7, nodes, pointer, None)
            .await
            .unwrap();
        [first, next]
    }

    /// The last write of a run whose root was at `at`.
    fn close(status: LifecycleState, at: i64) -> Vec<NodeWrite> {
        vec![NodeWrite {
            expected: ExpectedVersion::Vt(VersionedTransition::new(1, at)),
            ..root(7, status, 2)
        }]
    }

    #[tokio::test]
    async fn a_close_and_its_next_run_are_written_together_or_not_at_all() {
        let store = InMemoryChasmNodeStore::new();
        let [first, next] = a_run_and_its_next(&store).await;
        let started = store.current_run("ns", 7, "chain").await.unwrap().unwrap();
        let follows = current("next".into(), "", LifecycleState::Running);
        let start = vec![root(7, LifecycleState::Running, 1)];
        let before = store.load_execution(&first).await.unwrap();

        let changed = close(LifecycleState::Completed, 9);
        let closes = close(LifecycleState::Completed, 1);
        let not_new = close(LifecycleState::Running, 1);
        let other = current("other".into(), "request", LifecycleState::Running);
        for (close, start, closing) in [
            (&changed, &start, &started),
            (&closes, &not_new, &started),
            (&closes, &start, &other),
        ] {
            let outcome = store
                .persist_continuation(
                    &next,
                    7,
                    close.clone(),
                    start.clone(),
                    follows.clone(),
                    closing.clone(),
                )
                .await
                .unwrap();
            assert!(matches!(outcome, NodePersistOutcome::Conflict { .. }));
            assert_eq!(store.load_execution(&first).await.unwrap(), before);
            assert!(store.load_execution(&next).await.unwrap().is_empty());
            let pointer = store.current_run("ns", 7, "chain").await.unwrap();
            assert_eq!(pointer.as_ref(), Some(&started));
        }

        let outcome = store
            .persist_continuation(&next, 7, closes, start, follows.clone(), started)
            .await
            .unwrap();
        assert_eq!(outcome, NodePersistOutcome::Applied);
        let closed = store.load_execution(&first).await.unwrap();
        assert_eq!(
            closed[0].1.metadata.lifecycle_state,
            Some(LifecycleState::Completed)
        );
        assert_eq!(store.load_execution(&next).await.unwrap().len(), 1);
        let pointer = store.current_run("ns", 7, "chain").await.unwrap();
        assert_eq!(pointer, Some(follows));
        let listed = listed(&store, "ns").await.unwrap();
        assert_eq!(listed, [("chain".to_owned(), "next".to_owned(), false)]);
    }

    #[tokio::test]
    async fn a_closed_run_that_owes_work_stays_in_the_scan_behind_its_next_run() {
        let store = InMemoryChasmNodeStore::new();
        let [_, next] = a_run_and_its_next(&store).await;
        let started = store.current_run("ns", 7, "chain").await.unwrap().unwrap();
        let follows = current("next".into(), "", LifecycleState::Running);
        let close = close(LifecycleState::Running, 1);
        let start = vec![root(7, LifecycleState::Running, 1)];
        store
            .persist_continuation(&next, 7, close, start, follows, started)
            .await
            .unwrap();
        let listed = listed(&store, "ns").await.unwrap();
        let row = |run: &str, replaced| ("chain".to_owned(), run.to_owned(), replaced);
        assert_eq!(listed, [row("next", false), row("first", true)]);
    }

    #[tokio::test]
    async fn scan_orders_namespaces_archetypes_and_business_ids_with_exclusive_cursors() {
        let store = InMemoryChasmNodeStore::new();
        for (namespace, archetype, business, status) in [
            ("b", 1, "a", LifecycleState::Running),
            ("a", u32::MAX, "a", LifecycleState::Running),
            ("a", 0, "z", LifecycleState::Running),
            ("a", 0, "a", LifecycleState::Running),
            ("a", 0, "b", LifecycleState::Completed),
        ] {
            let key = ExecutionKey::new(namespace, business, format!("{archetype}-{business}"));
            store
                .persist_new_execution(
                    &key,
                    archetype,
                    vec![root(archetype, status, 1)],
                    current(key.run_id.clone(), "request", status),
                    None,
                )
                .await
                .unwrap();
        }
        let all = store
            .scan_current_executions(LifecycleState::Running, None, 10)
            .await
            .unwrap();
        let keys: Vec<_> = all
            .iter()
            .map(|row| {
                (
                    row.key.namespace_id.as_str(),
                    row.archetype_id,
                    row.key.business_id.as_str(),
                )
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                ("a", 0, "a"),
                ("a", 0, "z"),
                ("a", u32::MAX, "a"),
                ("b", 1, "a")
            ]
        );
        let after = CurrentExecutionCursor {
            namespace_id: "a".into(),
            archetype_id: 0,
            business_id: "missing".into(),
        };
        assert_eq!(
            store
                .scan_current_executions(LifecycleState::Running, Some(after), 2)
                .await
                .unwrap(),
            all[1..3]
        );
        assert_eq!(
            store
                .scan_current_executions(LifecycleState::Completed, None, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .scan_current_executions(LifecycleState::Failed, None, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn production_sql_never_names_the_old_pointer() {
        fn check(path: &std::path::Path) {
            for entry in std::fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    check(&path);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    let source = std::fs::read_to_string(&path).unwrap();
                    let production = source.split("#[cfg(test)]").next().unwrap();
                    let normalized = production
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_ascii_lowercase();
                    assert!(
                        !normalized.contains("chasm_current_run"),
                        "legacy access in {}",
                        path.display()
                    );
                }
            }
        }
        check(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    }
}
