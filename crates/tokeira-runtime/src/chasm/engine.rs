//! The concrete CHASM engine: transition orchestration, persistence, long-poll,
//! dispatch, the single physical timer, and the visibility hook.
//!
//! [`ChasmEngine`] is the runtime side of the substrate. It loads an execution's
//! node tree from the [`ChasmNodeRepository`], drives a transition through the pure
//! [`NodeTree::close_transaction`], persists the dirty-node set CAS-fenced, and
//! then applies the derived effects post-commit: dispatch surviving side-effect
//! tasks, arm at most one physical timer at the earliest pure-task deadline, emit
//! search attributes to visibility, and wake long-poll waiters. The pure crate
//! decides *what*; the engine performs the I/O *when* and *under what fence*
//! (`crates/tokeira-runtime/AGENTS.md`).

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{HintGate, Rediscovery, ResourceKey};

use std::{
    borrow::Cow,
    cell::RefCell,
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use tokeira_chasm::{
    BusinessIdConflictPolicy, BusinessIdReusePolicy, ChasmError, ComponentRef, Context,
    DispatchableTask, ExecutionInfo, ExecutionKey, LifecycleState, MutableContext, NodeTree,
    OpenComponent, OutboxValidator, Registry, ScheduledTask, Staleness, TaskId, TaskOutcome,
    TaskValidity, TransitionResult, VersionedTransition, VisibilitySnapshot,
};
use tokeira_storage::{
    ChasmNodeRepository, ConflictsExhausted, CurrentRun, ExpectedVersion, NodePersistOutcome,
    NodeWrite, PersistenceCapacityExhausted, StorageClosed, is_store_outage,
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{
    CommitOutcome, Engine, NewExecution, NotifyEvent, PollRequest, ReadOutcome, StagedTask,
    StartOutcome, StartRequest, UpdateOutcome, UpdateRequest,
};

/// The encoded path of an execution's root component node. The MVP materializes a
/// component from this single node (see the module doc); it is the empty key, so a
/// whole-execution range scan begins at it.
pub const ROOT_PATH: &[u8] = b"";

/// How often a waiting poll reads its execution although nothing has woken it.
///
/// Every node can commit to every execution, and a commit wakes only the polls of its
/// own node. In v1.32.0 one node has the execution and all of its polls, so they learn
/// at once. Each open poll costs one read of the execution in this time.
const POLL_REREAD_INTERVAL: Duration = Duration::from_secs(10);

/// How long a poll waits before the first of these reads: at random between half of
/// [`POLL_REREAD_INTERVAL`] and all of it. Many polls begin together, for example when
/// a node has stopped and its clients poll again. With one interval for all they would
/// also read together, again and again.
fn first_reread_interval() -> Duration {
    let half = POLL_REREAD_INTERVAL / 2;
    let drawn = Uuid::new_v4().as_u128() % (half.as_millis() + 1);
    half + Duration::from_millis(drawn as u64)
}

// Classify stored bytes before the engine turns the cause into text. The
// history service reports DATA_LOSS to the frontend, which hides the details
// (common/rpc/interceptor/service_error_interceptor.go:47-52 and
// common/rpc/interceptor/frontend_service_error.go:43-44 @ v1.32.0).
pub(super) fn damaged_component(error: &impl std::fmt::Debug) -> ChasmError {
    tracing::error!(?error, "cannot decode stored component data");
    ChasmError::Unavailable("internal history service error".into())
}

/// What a failed call of the node store means to the engine's caller.
///
/// The caller may send its request again after a conflict, after a store that this
/// node has closed because it stops, after one that didn't answer, and after one that
/// had no connection to spare. Each has a variant of its own, apart from the failures
/// that no repetition helps. v1.32.0 passes a store failure to the caller as it is,
/// and its store reports one as `UNAVAILABLE`
/// (`service/history/chasm_engine.go:1293-1340` and
/// `common/persistence/sql/common.go:52-80 @ v1.32.0`).
fn store_error(call: &str, error: &anyhow::Error) -> ChasmError {
    if let Some(closed) = error.downcast_ref::<StorageClosed>() {
        return ChasmError::Unavailable(closed.to_string());
    }
    if error.is::<PersistenceCapacityExhausted>() {
        return ChasmError::StoreAtCapacity;
    }
    if let Some(form) = tokeira_storage::codec::UnknownStoredForm::in_chain(error) {
        tracing::warn!(call, %form, "stored component needs a newer release");
        return ChasmError::Unavailable(
            "stored data is not readable by this node, please retry".into(),
        );
    }
    if tokeira_storage::codec::is_undecodable(error) {
        return damaged_component(error);
    }
    let message = format!("{call}: {error}");
    // Asked first, because DSQL's own refusal counts as an outage as well, and only a
    // conflict says that nothing was written.
    if ConflictsExhausted::in_chain(error) {
        ChasmError::StoreConflict(message)
    } else if is_store_outage(error) {
        ChasmError::StoreUnavailable(message)
    } else {
        ChasmError::Internal(message)
    }
}

/// The sink for post-commit side-effect dispatch (Requirement 7.6, 7.8). The real
/// implementation enqueues to matching; the engine only hands it the surviving
/// tasks **after** the commit lands, so dispatch stays a derived effect.
#[async_trait]
pub trait DispatchSink: Send + Sync {
    /// Dispatch the surviving side-effect tasks of a committed transition for the
    /// given execution. The `key` identifies which execution the tasks belong to —
    /// a [`DispatchableTask`] carries only its owning node path, so the sink needs
    /// the key to route the task (e.g. onto a per-execution or per-task-queue
    /// queue) and to build a worker task token that addresses the execution.
    async fn dispatch(
        &self,
        key: &ExecutionKey,
        tasks: Vec<DispatchableTask>,
    ) -> anyhow::Result<()>;
}

/// The sink for derived visibility writes (Requirement 10.3). The real
/// implementation writes to `tokeira-projection`; it is off the correctness path.
///
/// The hook carries the component's typed [`VisibilitySnapshot`] (produced on
/// transition close) plus the fields only the engine knows — the `archetype_id`
/// and the committed [`VersionedTransition`] — which the projection adapter stamps
/// onto the record before writing (`reference/DECISION-visibility-engine-adapter.md`).
#[async_trait]
pub trait VisibilitySink: Send + Sync {
    /// Record a component's typed visibility snapshot for a committed transition.
    async fn record(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        version: VersionedTransition,
        snapshot: VisibilitySnapshot,
    ) -> anyhow::Result<()>;

    /// Remove an execution from lists and counts for good. `version` is newer than any
    /// transition that the execution has committed, so none of those can bring it back.
    async fn delete(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        version: VersionedTransition,
    ) -> anyhow::Result<()>;
}

/// A [`DispatchSink`] that collects dispatched tasks in memory for tests.
#[derive(Debug, Default)]
pub struct CollectingDispatchSink {
    /// Every `(execution, task)` handed to the sink, in dispatch order.
    pub dispatched: Mutex<Vec<(ExecutionKey, DispatchableTask)>>,
}

#[async_trait]
impl DispatchSink for CollectingDispatchSink {
    async fn dispatch(
        &self,
        key: &ExecutionKey,
        tasks: Vec<DispatchableTask>,
    ) -> anyhow::Result<()> {
        let mut guard = self
            .dispatched
            .lock()
            .map_err(|_| anyhow::anyhow!("dispatch sink mutex poisoned"))?;
        for task in tasks {
            guard.push((key.clone(), task));
        }
        Ok(())
    }
}

/// A [`VisibilitySink`] that collects emitted attributes in memory for tests.
#[derive(Debug, Default)]
pub struct CollectingVisibilitySink {
    /// Every `(execution, snapshot)` pair recorded, in commit order.
    pub recorded: Mutex<Vec<(ExecutionKey, VisibilitySnapshot)>>,
    /// Every `(execution, version)` that was deleted, in order.
    pub deleted: Mutex<Vec<(ExecutionKey, VersionedTransition)>>,
}

#[async_trait]
impl VisibilitySink for CollectingVisibilitySink {
    async fn record(
        &self,
        key: &ExecutionKey,
        _archetype_id: u32,
        _version: VersionedTransition,
        snapshot: VisibilitySnapshot,
    ) -> anyhow::Result<()> {
        self.recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("visibility sink mutex poisoned"))?
            .push((key.clone(), snapshot));
        Ok(())
    }

    async fn delete(
        &self,
        key: &ExecutionKey,
        _archetype_id: u32,
        version: VersionedTransition,
    ) -> anyhow::Result<()> {
        self.deleted
            .lock()
            .map_err(|_| anyhow::anyhow!("visibility sink mutex poisoned"))?
            .push((key.clone(), version));
        Ok(())
    }
}

/// A [`VisibilitySink`] that drops everything. For deployments that do not yet
/// project CHASM component search attributes — the projection plane is off the
/// correctness path, so discarding is safe (visibility is a derived read model
/// that can be rebuilt from authoritative history).
#[derive(Debug, Default)]
pub struct NoopVisibilitySink;

#[async_trait]
impl VisibilitySink for NoopVisibilitySink {
    async fn record(
        &self,
        _key: &ExecutionKey,
        _archetype_id: u32,
        _version: VersionedTransition,
        _snapshot: VisibilitySnapshot,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn delete(
        &self,
        _key: &ExecutionKey,
        _archetype_id: u32,
        _version: VersionedTransition,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Whether an external delivery committed its transition or was already obsolete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutcomeApplied {
    /// The outcome and task removal committed under the same fence.
    Applied(UpdateOutcome),
    /// The exact side-effect task is no longer held; state was not changed.
    NotHeld,
    /// The execution has no root node.
    ExecutionMissing,
}

/// Engine tuning, characterized by behaviour, not deployment (`AGENTS`
/// Configuration).
#[derive(Debug, Clone)]
pub struct ChasmEngineConfig {
    /// Bound on optimistic-concurrency reload-and-retry attempts (Requirement
    /// 9.5).
    pub max_commit_retries: u32,
}

impl Default for ChasmEngineConfig {
    fn default() -> Self {
        Self {
            max_commit_retries: 16,
        }
    }
}

/// The runtime read/write context handed to component code during a transition.
///
/// It is the concrete [`MutableContext`] the typed engine builds around one
/// execution: reads expose the execution's identity, summary, and logical clock;
/// writes **stage** tasks and a dirty flag that the engine applies to the node tree
/// after the closure returns (so the borrow of the tree and the borrow of the
/// component do not collide). A read path uses the same type but only as
/// `&dyn Context`, which exposes no mutation.
///
/// An embedder that decides more about a commit than [`TypedEngine`](super::TypedEngine)
/// lets it decide makes one itself, and puts what it took in into the request.
#[derive(Debug)]
pub struct TransitionContext {
    key: ExecutionKey,
    info: ExecutionInfo,
    now: i64,
    staged_tasks: Vec<StagedTask>,
    resolved: Vec<TaskId>,
    dirtied: bool,
}

impl TransitionContext {
    /// Build a context for one execution at `execution_vt` and logical time `now`.
    pub fn new(key: ExecutionKey, execution_vt: VersionedTransition, now: i64) -> Self {
        Self {
            key,
            info: ExecutionInfo {
                state_transition_count: execution_vt.transition_count,
                approximate_state_size: 0,
                close_time_unix_nanos: None,
            },
            now,
            staged_tasks: Vec::new(),
            resolved: Vec::new(),
            dirtied: false,
        }
    }

    /// The tasks the closure staged, consumed by the engine to build the
    /// [`UpdateRequest`].
    pub fn take_staged_tasks(&mut self) -> Vec<StagedTask> {
        std::mem::take(&mut self.staged_tasks)
    }

    /// Consume task resolutions for the same fenced transition as the mutation.
    pub fn take_resolved_tasks(&mut self) -> Vec<TaskId> {
        std::mem::take(&mut self.resolved)
    }
}

impl Context for TransitionContext {
    fn execution_key(&self) -> &ExecutionKey {
        &self.key
    }

    fn execution_info(&self) -> ExecutionInfo {
        self.info
    }

    fn now_unix_nanos(&self) -> i64 {
        self.now
    }
}

impl MutableContext for TransitionContext {
    fn resolve_task(&mut self, id: TaskId) {
        self.resolved.push(id);
    }
    fn add_task(
        &mut self,
        kind: tokeira_chasm::TaskKind,
        task_type_id: u32,
        payload: Vec<u8>,
        fire_at_unix_nanos: Option<i64>,
    ) -> Result<(), ChasmError> {
        self.staged_tasks.push(StagedTask {
            kind,
            task_type_id,
            payload,
            fire_at_unix_nanos,
        });
        Ok(())
    }

    fn mark_dirty(&mut self) -> Result<(), ChasmError> {
        // The engine always rewrites and re-stamps the root data node on an update,
        // so the flag is advisory; recording it keeps the contract honest and lets
        // future multi-node materialization act on it.
        self.dirtied = true;
        Ok(())
    }
}

/// Judges the tasks of a root when a transition closes. They only ask, so those of one type
/// share a decoded component. The cell is there because a close asks through a shared reference.
struct RootAtClose<'a> {
    component: RefCell<OpenComponent<'a>>,
    ctx: &'a dyn Context,
}

impl OutboxValidator for RootAtClose<'_> {
    // The engine has one component for each execution, so there is only one node to ask about.
    fn validate(&self, _: &[u8], task: &ScheduledTask) -> Result<TaskValidity, ChasmError> {
        self.component.borrow_mut().validate_task(task, self.ctx)
    }
}

#[derive(Clone, Copy, Debug)]
struct ArmedTimer {
    /// Of the state that has this deadline.
    version: VersionedTransition,
    deadline: Option<i64>,
    attempted: bool,
}

/// The concrete CHASM engine (Requirement 6).
///
/// Holds the node repository, the immutable component [`Registry`], the dispatch
/// and visibility sinks, and the per-execution long-poll/timer registries. It is
/// cheap to clone-share behind an `Arc`.
pub struct ChasmEngine {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    repo: Arc<dyn ChasmNodeRepository>,
    registry: Arc<Registry>,
    dispatch: Arc<dyn DispatchSink>,
    visibility: Arc<dyn VisibilitySink>,
    config: ChasmEngineConfig,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// Per-execution wake handles for monotonic long-poll (Requirement 6.5).
    pollers: Mutex<HashMap<ExecutionKey, Arc<Notify>>>,
    /// At most one armed physical-timer deadline per execution (Requirement 7.6).
    /// Engine-local, non-replicated state that never bumps the VT (Requirement
    /// 7.7).
    timers: Mutex<HashMap<ExecutionKey, ArmedTimer>>,
    pub(crate) timer_wake: crate::deadline_wake::DeadlineWake,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for ChasmEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChasmEngine")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// Deadline and poller hints name an execution the same way.
#[cfg(any(test, feature = "test-support"))]
fn execution_hint_resource(key: &ExecutionKey) -> ResourceKey {
    ResourceKey::Named {
        domain: "chasm-execution".into(),
        key: format!("{}/{}/{}", key.namespace_id, key.business_id, key.run_id),
    }
}

impl ChasmEngine {
    /// Attach before sharing the engine; timer indexes retain the same stack gate.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.timer_wake
            .set_hint_gate(gate.clone(), "chasm_deadline", "ChasmSweepPass::run_once");
        self.hint_gate = gate;
        self
    }

    /// Construct an engine with default tuning and a system-time logical clock.
    pub fn new(
        repo: Arc<dyn ChasmNodeRepository>,
        registry: Arc<Registry>,
        dispatch: Arc<dyn DispatchSink>,
        visibility: Arc<dyn VisibilitySink>,
    ) -> Self {
        Self {
            repo,
            registry,
            dispatch,
            visibility,
            config: ChasmEngineConfig::default(),
            clock: Arc::new(default_now_unix_nanos),
            pollers: Mutex::new(HashMap::new()),
            timers: Mutex::new(HashMap::new()),
            timer_wake: crate::deadline_wake::DeadlineWake::default(),
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
        }
    }

    /// Override the engine tuning.
    pub fn with_config(mut self, config: ChasmEngineConfig) -> Self {
        self.config = config;
        self
    }

    /// Override the logical clock (tests inject a fixed clock for determinism).
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    /// The component registry this engine resolves archetypes against.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The engine tuning.
    pub fn config(&self) -> &ChasmEngineConfig {
        &self.config
    }

    /// The engine's current logical time, in Unix nanoseconds.
    pub fn now(&self) -> i64 {
        (self.clock)()
    }

    /// The armed physical-timer deadline for an execution, if any (test/inspection
    /// surface for "single earliest pure timer", Requirement 7.6).
    pub fn armed_timer(&self, key: &ExecutionKey) -> Option<i64> {
        self.timers
            .lock()
            .ok()
            .and_then(|timers| timers.get(key).and_then(|entry| entry.deadline))
    }

    /// Snapshot every execution that currently has an armed timer deadline, as
    /// `(key, deadline)` pairs, for inspection. The sweeper selects only due entries
    /// under the lock. Engine-local, non-replicated state (Requirement 7.7).
    pub fn armed_timers_snapshot(&self) -> Vec<(ExecutionKey, i64)> {
        let mut snapshot: Vec<_> = self
            .timers
            .lock()
            .map(|timers| {
                timers
                    .iter()
                    .filter_map(|(key, deadline)| deadline.deadline.map(|d| (key.clone(), d)))
                    .collect()
            })
            .unwrap_or_default();
        snapshot.sort_by(|(a, _), (b, _)| {
            (&a.namespace_id, &a.business_id, &a.run_id).cmp(&(
                &b.namespace_id,
                &b.business_id,
                &b.run_id,
            ))
        });
        snapshot
    }

    /// Plan under the index lock without copying executions. An attempted past
    /// deadline is left to reconciliation, so a failed evaluator cannot spin.
    pub(crate) fn timer_delay(
        &self,
        now: i64,
        interval: std::time::Duration,
    ) -> std::time::Duration {
        self.timers
            .lock()
            .expect("timer registry not poisoned")
            .values()
            .filter_map(|entry| {
                entry.deadline.and_then(|due| {
                    if due > now {
                        Some(std::time::Duration::from_nanos(
                            u64::try_from(i128::from(due) - i128::from(now))
                                .expect("i64 timestamp distance fits u64"),
                        ))
                    } else if !entry.attempted {
                        Some(std::time::Duration::ZERO)
                    } else {
                        None
                    }
                })
            })
            .fold(interval, std::cmp::min)
    }

    /// Claim only due executions for this pass, copying no future entries. The
    /// caller must evaluate each selection; only a full pass releases failures.
    pub(crate) fn due_timers(&self, now: i64, full: bool) -> Vec<(ExecutionKey, i64)> {
        let mut timers = self.timers.lock().expect("timer registry not poisoned");
        let mut due = Vec::new();
        for (key, entry) in timers.iter_mut() {
            if full {
                entry.attempted = false;
            }
            if !entry.attempted
                && let Some(deadline) = entry.deadline.filter(|deadline| *deadline <= now)
            {
                // Failed evaluations remain armed but are not retried by unrelated
                // deadline wakes. Periodic reconciliation releases this suppression.
                entry.attempted = true;
                due.push((key.clone(), deadline));
            }
        }
        due.sort_by(|(a, da), (b, db)| {
            (da, &a.namespace_id, &a.business_id, &a.run_id).cmp(&(
                db,
                &b.namespace_id,
                &b.business_id,
                &b.run_id,
            ))
        });
        due
    }

    /// Load an execution's node tree plus the per-node baseline VTs that fence the
    /// next commit. The execution clock is reconstructed as the maximum node VT
    /// (every committed transition stamps at least one node with the committing
    /// VT, so the max equals the execution clock).
    /// Resolve the current run for `(namespace_id, archetype_id, business_id)` — the run a bare-id
    /// (empty `run_id`) request addresses (`activity-executions-first-class` Req 1).
    /// Authoritative: delegates to the node store's current-run pointer, never the
    /// visibility projection.
    pub async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>, ChasmError> {
        self.repo
            .current_run(namespace_id, archetype_id, business_id)
            .await
            .map_err(|error| store_error("resolve current run", &error))
    }

    /// List at most `limit` executions of a namespace after `after`, open and closed
    /// and of every archetype
    /// ([`namespace_executions`](ChasmNodeRepository::namespace_executions)). For the
    /// deletion of the namespace: visibility could miss one, the nodes can't.
    pub async fn namespace_executions(
        &self,
        namespace_id: &str,
        after: Option<&ExecutionKey>,
        limit: usize,
    ) -> Result<Vec<ExecutionKey>, ChasmError> {
        self.repo
            .namespace_executions(namespace_id, after, limit)
            .await
            .map_err(|error| store_error("list the namespace's executions", &error))
    }

    /// Resolve the current run for `(namespace_id, archetype_id, business_id)` into
    /// a root [`ComponentRef`]. The pointer names the run; the run's root supplies
    /// the execution clock and its creation stamp, so the reference equals the one
    /// the latest commit minted rather than carrying placeholder stamps. The current
    /// run may already be closed — the pointer follows the latest run whatever its
    /// lifecycle. `None` when no run is current for the id, or when the current
    /// run's nodes are gone (a delete that landed after the pointer read; the store
    /// removes both together). Authoritative: the node store, never the projection.
    pub async fn current_reference(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<ComponentRef>, ChasmError> {
        let Some(current) = self
            .current_run(namespace_id, archetype_id, business_id)
            .await?
        else {
            return Ok(None);
        };
        let key = ExecutionKey::new(namespace_id, business_id, current.run_id);
        let (tree, _) = self.load_tree(&key).await?;
        Ok(tree.node(ROOT_PATH).map(|root| {
            self.root_ref(
                &key,
                root.metadata.component_type_id,
                tree.execution_vt(),
                root.metadata.initial_versioned_transition,
            )
        }))
    }

    /// Apply an external outcome only while the exact side-effect task is held.
    /// Component bytes and removal commit under one fence, so duplicates and late
    /// deliveries are inert. Conflicts reload and rerun the pure handler up to the
    /// configured bound; handler errors persist nothing.
    pub async fn apply_side_effect_outcome(
        &self,
        target: &ExecutionKey,
        task_type_id: u32,
        task_id: TaskId,
        outcome: TaskOutcome,
    ) -> Result<OutcomeApplied, ChasmError> {
        let attempts = self.config.max_commit_retries.max(1);
        for _ in 0..attempts {
            let (mut tree, baseline) = self.load_tree(target).await?;
            let Some(root) = tree.node(ROOT_PATH) else {
                return Ok(OutcomeApplied::ExecutionMissing);
            };
            let Some(task) = root
                .metadata
                .outbox
                .side_effect_tasks
                .iter()
                .find(|task| task.id == task_id && task.task_type_id == task_type_id)
                .cloned()
            else {
                return Ok(OutcomeApplied::NotHeld);
            };
            // Closed lifecycle means every callback has settled. A held task on
            // such a root is anomalous; expose it rather than mutate closed state.
            // Completed activities with pending callbacks remain lifecycle Running.
            if root
                .metadata
                .lifecycle_state
                .is_some_and(LifecycleState::is_closed)
            {
                return Err(ChasmError::ExecutionClosed);
            }
            let archetype_id = root.metadata.component_type_id;
            let initial_vt = root.metadata.initial_versioned_transition;
            let data = root.data.as_deref().ok_or_else(|| {
                ChasmError::Validation("CHASM root has no component data".to_owned())
            })?;
            let mut ctx = TransitionContext::new(target.clone(), tree.execution_vt(), self.now());
            let data =
                self.registry
                    .apply_outcome(archetype_id, data, &task, &outcome, &mut ctx)?;
            tree.set_data(ROOT_PATH, Some(data))?;
            self.apply_context(&mut tree, &mut ctx)?;
            // This engine-owned drop is the delivery fence even if a handler
            // forgets to request resolution itself.
            tree.resolve_task(ROOT_PATH, task_id)?;
            let (lifecycle, visibility) = self.derive_root(&mut tree, &ctx)?;
            let vt = next_vt(tree.execution_vt());
            let result = self.close_root(&mut tree, vt, &ctx)?;
            if matches!(
                self.commit(target, &baseline, &result).await?,
                NodePersistOutcome::Conflict { .. }
            ) {
                continue;
            }
            self.post_commit(target, result, archetype_id, vt, visibility)
                .await?;
            return Ok(OutcomeApplied::Applied(UpdateOutcome {
                reference: self.root_ref(target, archetype_id, vt, initial_vt),
                execution_vt: vt,
                closed: lifecycle.is_closed(),
            }));
        }
        Err(ChasmError::RetriesExhausted { attempts })
    }

    /// Execute the currently held due pure tasks in `(deadline, id)` order under
    /// one fenced transition. Validation is repeated against each preceding
    /// handler's result, and tasks resolved by an earlier handler are skipped.
    /// Newly staged tasks wait for a later pass, bounding each transition's work.
    ///
    /// Returns the earliest deadline that is left, with the version of the state that has
    /// it: the committed one, or the one that was read if nothing was due. `None` if there
    /// is no such execution.
    pub async fn execute_due_pure_tasks(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> Result<Option<(VersionedTransition, Option<i64>)>, ChasmError> {
        let attempts = self.config.max_commit_retries.max(1);
        for _ in 0..attempts {
            let (mut tree, baseline) = self.load_tree(key).await?;
            let Some(root) = tree.node(ROOT_PATH) else {
                return Ok(None);
            };
            let archetype_id = root.metadata.component_type_id;
            let mut due: Vec<ScheduledTask> = root
                .metadata
                .outbox
                .pure_tasks
                .iter()
                .filter(|task| task.fire_at_unix_nanos.is_some_and(|at| at <= now))
                .cloned()
                .collect();
            due.sort_by_key(|task| {
                (
                    task.fire_at_unix_nanos,
                    task.id.versioned_transition.namespace_failover_version,
                    task.id.versioned_transition.transition_count,
                    task.id.offset,
                )
            });
            if due.is_empty() {
                let next = root.metadata.outbox.earliest_pure_deadline();
                return Ok(Some((tree.execution_vt(), next)));
            }
            // A closed root cannot legitimately hold work. Preserve an empty
            // stale wake as a no-op, but surface a held-task lifecycle anomaly.
            if root
                .metadata
                .lifecycle_state
                .is_some_and(LifecycleState::is_closed)
            {
                return Err(ChasmError::ExecutionClosed);
            }
            let data = root.data.as_deref().ok_or_else(|| {
                ChasmError::Validation("CHASM root has no component data".to_owned())
            })?;
            let mut ctx = TransitionContext::new(key.clone(), tree.execution_vt(), now);
            let (changed, settled) = self.run_due(archetype_id, data, &due, &mut ctx)?;
            if changed.is_some() {
                tree.set_data(ROOT_PATH, changed)?;
            }
            self.change_tasks(&mut tree, settled, ctx.take_staged_tasks())?;
            let (_, visibility) = self.derive_root(&mut tree, &ctx)?;
            let vt = next_vt(tree.execution_vt());
            let result = self.close_root(&mut tree, vt, &ctx)?;
            let next = result.earliest_pure_deadline_unix_nanos;
            if matches!(
                self.commit(key, &baseline, &result).await?,
                NodePersistOutcome::Conflict { .. }
            ) {
                continue;
            }
            self.post_commit(key, result, archetype_id, vt, visibility)
                .await?;
            return Ok(Some((vt, next)));
        }
        Err(ChasmError::RetriesExhausted { attempts })
    }

    /// Carry out those of the tasks in `due` that still count, one after the other, on the
    /// component in `data`. Returns its new data and the tasks that are settled by that.
    /// What they staged is in `ctx`.
    ///
    /// Without new data no task ran, and what is stored has to stay: another version of the
    /// component may have fields in it that this one doesn't know.
    ///
    /// It isn't part of its async caller, because a component needn't be `Send`.
    fn run_due(
        &self,
        archetype_id: u32,
        data: &[u8],
        due: &[ScheduledTask],
        ctx: &mut TransitionContext,
    ) -> Result<(Option<Vec<u8>>, Vec<TaskId>), ChasmError> {
        let mut component = self.registry.open(archetype_id, data);
        let mut settled = Vec::new();
        for task in due {
            if settled.contains(&task.id) {
                continue;
            }
            if component.validate_task(task, ctx)? == TaskValidity::Valid {
                component.execute_pure(task, ctx)?;
                settled.append(&mut ctx.take_resolved_tasks());
            }
            settled.push(task.id);
        }
        let changed = match component.into_data() {
            Cow::Owned(data) => Some(data),
            Cow::Borrowed(_) => None,
        };
        Ok((changed, settled))
    }

    fn derive_root(
        &self,
        tree: &mut NodeTree,
        ctx: &dyn Context,
    ) -> Result<(LifecycleState, Option<VisibilitySnapshot>), ChasmError> {
        let root = tree.node(ROOT_PATH).ok_or(ChasmError::ExecutionNotFound)?;
        let id = root.metadata.component_type_id;
        let data = root
            .data
            .as_deref()
            .ok_or_else(|| ChasmError::Validation("CHASM root has no component data".to_owned()))?;
        let (lifecycle, visibility) = self.registry.derive_root(id, data, ctx)?;
        tree.set_lifecycle(ROOT_PATH, lifecycle)?;
        Ok((lifecycle, visibility))
    }

    /// Snapshot a root for archetype routing; callers must still fence any writes
    /// because this read is only a derived scheduling hint.
    pub async fn root_node(
        &self,
        key: &ExecutionKey,
    ) -> Result<Option<tokeira_chasm::ChasmNode>, ChasmError> {
        let (tree, _) = self.load_tree(key).await?;
        Ok(tree.node(ROOT_PATH).cloned())
    }

    fn close_root(
        &self,
        tree: &mut NodeTree,
        vt: VersionedTransition,
        ctx: &dyn Context,
    ) -> Result<TransitionResult, ChasmError> {
        let root = tree.node(ROOT_PATH).ok_or(ChasmError::ExecutionNotFound)?;
        let component_type_id = root.metadata.component_type_id;
        let data = root
            .data
            .clone()
            .ok_or_else(|| ChasmError::Validation("CHASM root has no component data".to_owned()))?;
        let component = RefCell::new(self.registry.open(component_type_id, &data));
        tree.close_transaction(vt, &RootAtClose { component, ctx })
    }

    fn apply_context(
        &self,
        tree: &mut NodeTree,
        ctx: &mut TransitionContext,
    ) -> Result<(), ChasmError> {
        self.change_tasks(tree, ctx.take_resolved_tasks(), ctx.take_staged_tasks())
    }

    /// Settle the root's tasks in `resolved`, and give it those in `staged`.
    fn change_tasks(
        &self,
        tree: &mut NodeTree,
        resolved: Vec<TaskId>,
        staged: Vec<StagedTask>,
    ) -> Result<(), ChasmError> {
        for id in resolved {
            tree.resolve_task(ROOT_PATH, id)?;
        }
        for task in staged {
            tree.add_task(
                ROOT_PATH,
                task.kind,
                task.task_type_id,
                task.payload,
                task.fire_at_unix_nanos,
            )?;
        }
        Ok(())
    }

    async fn load_tree(
        &self,
        key: &ExecutionKey,
    ) -> Result<(NodeTree, HashMap<Vec<u8>, VersionedTransition>), ChasmError> {
        let nodes = self
            .repo
            .load_execution(key)
            .await
            .map_err(|error| store_error("load execution", &error))?;
        let mut tree = NodeTree::new();
        let mut baseline = HashMap::with_capacity(nodes.len());
        let mut max_vt = VersionedTransition::default();
        for (path, node) in nodes {
            let vt = node.metadata.versioned_transition;
            if vt.staleness_check(&max_vt) == Staleness::Advanced {
                max_vt = vt;
            }
            baseline.insert(path.clone(), vt);
            tree.load_node(path, node);
        }
        tree.set_loaded_execution_vt(max_vt);
        Ok((tree, baseline))
    }

    /// Persist the dirty-node set CAS-fenced on each node's baseline VT
    /// (Requirement 9.3, 9.4).
    async fn commit(
        &self,
        key: &ExecutionKey,
        baseline: &HashMap<Vec<u8>, VersionedTransition>,
        result: &TransitionResult,
    ) -> Result<NodePersistOutcome, ChasmError> {
        self.repo
            .persist_dirty(key, node_writes(baseline, result))
            .await
            .map_err(|error| store_error("persist dirty nodes", &error))
    }

    /// Apply `req` to the execution loaded as `tree`, at the logical time that `now`
    /// gives. `None` if the execution has moved on since the mutation was computed.
    ///
    /// `now` is asked only once the update has passed its checks and is staged. A task is
    /// kept or dropped by that time, so it should be the latest there is.
    fn apply_update(
        &self,
        tree: &mut NodeTree,
        req: UpdateRequest,
        now: impl FnOnce() -> i64,
    ) -> Result<Option<(TransitionResult, UpdateOutcome)>, ChasmError> {
        let root = tree.node(ROOT_PATH).ok_or(ChasmError::ExecutionNotFound)?;
        // Reject any mutating transition on a closed execution (Requirement 2.4).
        if root
            .metadata
            .lifecycle_state
            .is_some_and(LifecycleState::is_closed)
        {
            return Err(ChasmError::ExecutionClosed);
        }
        let archetype_id = root.metadata.component_type_id;
        let initial_vt = root.metadata.initial_versioned_transition;

        // Fence: if the live clock has moved past what the mutation was computed
        // against, reject so the caller reloads and recomputes (Requirement 9.5).
        if tree.execution_vt() != req.expected_execution_vt {
            return Ok(None);
        }

        tree.set_data(ROOT_PATH, Some(req.new_root_data))?;
        tree.set_lifecycle(ROOT_PATH, req.new_lifecycle)?;
        self.change_tasks(tree, req.resolved, req.tasks)?;

        let committed_vt = next_vt(tree.execution_vt());
        let ctx = TransitionContext::new(req.key, tree.execution_vt(), now());
        let result = self.close_root(tree, committed_vt, &ctx)?;
        let outcome = UpdateOutcome {
            reference: self.root_ref(&ctx.key, archetype_id, committed_vt, initial_vt),
            execution_vt: committed_vt,
            closed: req.new_lifecycle.is_closed(),
        };
        Ok(Some((result, outcome)))
    }

    /// Commit `close` on one execution and create `next`, which follows it under the same
    /// business ID, in one durable step.
    ///
    /// So a crash can't leave the one without the other, and nobody finds the business ID
    /// without a run in between. Both have the same logical time, and `next` becomes the
    /// current run. The closed one may still owe work to others
    /// ([`persist_continuation`](ChasmNodeRepository::persist_continuation)).
    ///
    /// Returns what [`update_component`](Engine::update_component) returns for `close`.
    /// After a conflict nothing is written, and the caller reloads and computes both
    /// again. That can't help once another run has the business ID, which is
    /// [`ChasmError::BusinessIdConflict`].
    ///
    /// The timers of both runs are armed and their waiting calls told before the work of
    /// either is handed out. Then this waits until both have been handed out. As for a
    /// single run, nothing limits how long the [`DispatchSink`] may take for that, so a
    /// caller that must go on has to set a limit of its own. The commit stands if it does,
    /// and the rebuild scanner hands out what wasn't.
    pub async fn update_and_start(
        &self,
        mut close: UpdateRequest,
        next: NewExecution,
    ) -> Result<CommitOutcome, ChasmError> {
        let closing_key = close.key.clone();
        let ExecutionKey {
            namespace_id,
            business_id,
            run_id,
        } = &closing_key;
        if next.key.namespace_id != *namespace_id
            || next.key.business_id != *business_id
            || next.key.run_id == *run_id
        {
            return Err(ChasmError::Internal(format!(
                "{:?} can't follow {closing_key:?}",
                next.key
            )));
        }
        let (mut tree, baseline) = self.load_tree(&closing_key).await?;
        let close_visibility = close.visibility.take();
        // One reading for both. The next run begins at the moment at which this one ends.
        let now = self.now();
        let Some((closed, outcome)) = self.apply_update(&mut tree, close, || now)? else {
            return Ok(CommitOutcome::Conflict);
        };
        let archetype_id = outcome.reference.archetype_id;
        let closing = self
            .current_run(namespace_id, archetype_id, business_id)
            .await?
            .filter(|current| current.run_id == *run_id)
            .ok_or_else(|| {
                ChasmError::BusinessIdConflict(format!(
                    "run id `{run_id}` is not the current one of business id `{business_id}`, \
                     so no run can follow it",
                ))
            })?;

        let mut tree = NodeTree::new();
        let mut ctx = TransitionContext::new(next.key.clone(), tree.execution_vt(), now);
        ctx.staged_tasks = next.tasks;
        let lifecycle = LifecycleState::Running;
        tree.create_node(
            ROOT_PATH.to_vec(),
            archetype_id,
            Some(lifecycle),
            Some(next.data),
        )?;
        self.apply_context(&mut tree, &mut ctx)?;
        let started_vt = next_vt(tree.execution_vt());
        let started = self.close_root(&mut tree, started_vt, &ctx)?;
        let current = CurrentRun {
            run_id: next.key.run_id.clone(),
            request_id: next.request_id.unwrap_or_default(),
            status: lifecycle,
            vt_epoch: started_vt,
        };
        let persisted = self
            .repo
            .persist_continuation(
                &next.key,
                archetype_id,
                node_writes(&baseline, &closed),
                node_writes(&HashMap::new(), &started),
                current,
                closing,
            )
            .await
            .map_err(|error| store_error("persist continuation", &error))?;
        if matches!(persisted, NodePersistOutcome::Conflict { .. }) {
            return Ok(CommitOutcome::Conflict);
        }
        // Both before the work of either, which can change the other run as well as its own.
        self.announce(&closing_key, &closed, outcome.execution_vt);
        self.announce(&next.key, &started, started_vt);
        // Side by side, because an executor may take long over what the close staged, and
        // the next run's first tasks shouldn't wait for that.
        tokio::join!(
            self.hand_out(
                &closing_key,
                closed,
                archetype_id,
                outcome.execution_vt,
                close_visibility,
            ),
            self.hand_out(
                &next.key,
                started,
                archetype_id,
                started_vt,
                next.visibility,
            ),
        );
        Ok(CommitOutcome::Applied(outcome))
    }

    /// Apply the derived effects of a committed transition (Requirement 7.6, 7.8,
    /// 10.3): arm the single physical timer, wake long-poll waiters, dispatch
    /// surviving side-effect tasks, and emit visibility.
    async fn post_commit(
        &self,
        key: &ExecutionKey,
        result: TransitionResult,
        archetype_id: u32,
        version: VersionedTransition,
        visibility: Option<VisibilitySnapshot>,
    ) -> Result<(), ChasmError> {
        self.announce(key, &result, version);
        self.hand_out(key, result, archetype_id, version, visibility)
            .await;
        Ok(())
    }

    /// Arm the timer of the committed transition to `version` and wake the calls that wait
    /// for one.
    fn announce(
        &self,
        key: &ExecutionKey,
        result: &TransitionResult,
        version: VersionedTransition,
    ) {
        self.arm_timer(key, version, result.earliest_pure_deadline_unix_nanos);
        // What a waiting call reads is committed. The effects after this write to the store
        // and may run an embedder's executor, and no caller should wait for those.
        self.wake_pollers(key);
    }

    /// Give the work of a committed transition to its executors, and its visibility to the
    /// projection. Called after [`announce`](Self::announce).
    async fn hand_out(
        &self,
        key: &ExecutionKey,
        result: TransitionResult,
        archetype_id: u32,
        version: VersionedTransition,
        visibility: Option<VisibilitySnapshot>,
    ) {
        if !result.side_effect_tasks.is_empty()
            && let Err(error) = self.dispatch.dispatch(key, result.side_effect_tasks).await
        {
            // The commit stands. Returning an error could invite replay of an
            // already-applied command; the rebuild scanner retries delivery.
            tracing::warn!(
                ?error,
                ?key,
                "CHASM dispatch failed; committed tasks remain pending"
            );
        }
        if let Some(snapshot) = visibility {
            // The snapshot carries the close time from the component's persisted state
            // (recorded on the terminal transition), so the runtime no longer stamps
            // it — that keeps every snapshot input recomputable from node state for
            // the repair scanner (Req 10.11). Visibility is a derived read model
            // strictly off the correctness path (Requirement 10.15): the authoritative
            // transition has already committed, so a failed projection write must not
            // fail the operation. Best-effort here; the scanner makes it durable.
            if let Err(error) = self
                .visibility
                .record(key, archetype_id, version, snapshot)
                .await
            {
                tracing::warn!(
                    ?error,
                    ?key,
                    "visibility projection write failed (off correctness path)"
                );
            }
        }
    }

    /// Arm at most one physical timer per execution at `deadline`, or none (Requirement
    /// 7.6). Replacing the entry is what enforces "at most one armed timer". `version` is
    /// that of the state which has this deadline. Returns whether it counts from now on.
    ///
    /// A commit is announced once the store has answered, and a rebuild and a sweep go by
    /// a root that they read before. Meanwhile another commit can be announced, whose
    /// deadline may be an earlier one. So an older version changes nothing here. The same
    /// version may replace itself: a sweep may have its deadline from the state itself, and
    /// that one counts more than the timer tasks'.
    ///
    /// Without a deadline and without an entry there is nothing to do. An entry made then
    /// would stay for ever if the timer was dropped because the execution has ended. An
    /// older version that comes after that finds no newer one and can arm its deadline. That
    /// costs one sweep, which finds nothing due.
    pub(crate) fn arm_timer(
        &self,
        key: &ExecutionKey,
        version: VersionedTransition,
        deadline: Option<i64>,
    ) -> bool {
        let Ok(mut timers) = self.timers.lock() else {
            return false;
        };
        // Compared under the lock, so that nothing newer comes in between.
        let counts = match timers.get(key) {
            Some(armed) => version.staleness_check(&armed.version) != Staleness::Behind,
            None => deadline.is_some(),
        };
        if !counts {
            return false;
        }
        timers.insert(
            key.clone(),
            ArmedTimer {
                version,
                deadline,
                attempted: false,
            },
        );
        // Mutation precedes the wake lock, as in the other deadline indexes.
        // Every i64 Unix-nanosecond timestamp fits OffsetDateTime's range.
        self.timer_wake.changed(
            deadline.map(|at| {
                time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(at))
                    .expect("i64 nanoseconds are representable")
            }),
            #[cfg(any(test, feature = "test-support"))]
            || vec![execution_hint_resource(key)],
        );
        true
    }

    /// Drop the timer of an execution that the store no longer has, whatever its version.
    /// An embedder can also call this for one that has ended. Such a one waits for nothing
    /// any more, and the engine would keep an entry without a deadline for it.
    ///
    /// Whoever has read the execution before that, such as a commit that is announced only
    /// now, can still arm a deadline. That does no harm: once it is due, the sweep finds no
    /// execution, or one that has ended, and drops the timer once more.
    pub fn drop_timer(&self, key: &ExecutionKey) {
        if let Ok(mut timers) = self.timers.lock() {
            timers.remove(key);
        }
    }

    /// The wake handle for an execution's long-pollers, created on first use.
    fn poller_notify(&self, key: &ExecutionKey) -> Arc<Notify> {
        let mut pollers = self.pollers.lock().expect("poller registry not poisoned");
        pollers.entry(key.clone()).or_default().clone()
    }

    /// Wake every long-poller waiting on an execution after its VT advanced.
    fn wake_pollers(&self, key: &ExecutionKey) {
        if let Ok(pollers) = self.pollers.lock()
            && let Some(notify) = pollers.get(key)
        {
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                notify,
                notify_waiters,
                "chasm_execution_wait",
                execution_hint_resource(key),
                vec![execution_hint_resource(key)],
                Rediscovery::Recheck("ChasmEngine::poll_component (next read)".into()),
            );
        }
    }

    /// Build a root [`ComponentRef`]: the addressable return-address to the root
    /// component as of `execution_vt`, created at `initial_vt`.
    fn root_ref(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        execution_vt: VersionedTransition,
        initial_vt: VersionedTransition,
    ) -> ComponentRef {
        ComponentRef::new(key.clone(), archetype_id, execution_vt, vec![], initial_vt)
    }

    /// Read the root component's snapshot, or `None` if the execution does not
    /// exist. Shared by [`read_component`](Engine::read_component) and the long-poll
    /// resolution path.
    async fn read_root(&self, key: &ExecutionKey) -> Result<Option<ReadOutcome>, ChasmError> {
        let (tree, _) = self.load_tree(key).await?;
        match tree.node(ROOT_PATH) {
            Some(root) => Ok(Some(ReadOutcome {
                // Temporal counts the path and encoded node for every persisted
                // CHASM entry (service/history/workflow/mutable_state_impl.go:575-579,
                // 2542-2548,7721-7728 and chasm/context.go:192-196 @ v1.32.0).
                // Here the node is split into postcard metadata (including tasks)
                // and component data. Standalone runs have no buffered workflow
                // events. Measure the same snapshot as the returned transition.
                state_size_bytes: tree.subtree(ROOT_PATH).try_fold(
                    0i64,
                    |total, (path, node)| {
                        let metadata =
                            tokeira_storage::codec::encode(&node.metadata).map_err(|e| {
                                ChasmError::Internal(format!("measure node metadata: {e}"))
                            })?;
                        Ok::<_, ChasmError>(
                            total
                                + (path.len()
                                    + metadata.len()
                                    + node.data.as_ref().map_or(0, Vec::len))
                                    as i64,
                        )
                    },
                )?,
                data: root.data.clone(),
                lifecycle: root.metadata.lifecycle_state,
                execution_vt: tree.execution_vt(),
            })),
            None => Ok(None),
        }
    }
}

impl ChasmEngine {
    async fn check_current_run_collision(&self, req: &StartRequest) -> Result<(), ChasmError> {
        // Creation may have won after admission but before the node load. Only a
        // current run can resolve on policy reload; an older run id cannot become
        // fresh through retries and must report the original business-id conflict.
        if self
            .current_run(
                &req.key.namespace_id,
                req.archetype_id,
                &req.key.business_id,
            )
            .await?
            .is_some_and(|current| current.run_id == req.key.run_id)
        {
            return Ok(());
        }
        Err(ChasmError::BusinessIdConflict(format!(
            "run id `{}` already exists for business id `{}` and is not current",
            req.key.run_id, req.key.business_id,
        )))
    }

    /// Whether the current run of a business id is closed for a start with the same id,
    /// and how. The stored lifecycle says when the run's work is over, and that can be
    /// long after its close: a completion may wait for a receiver that doesn't answer.
    fn lifecycle_for_start(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        root: &ReadOutcome,
    ) -> Result<Option<LifecycleState>, ChasmError> {
        let (Some(LifecycleState::Running), Some(data)) = (root.lifecycle, root.data.as_deref())
        else {
            return Ok(root.lifecycle);
        };
        let ctx = TransitionContext::new(key.clone(), root.execution_vt, self.now());
        let lifecycle = self
            .registry
            .lifecycle_for_start(archetype_id, data, &ctx)?;
        Ok(lifecycle.or(root.lifecycle))
    }

    pub(super) async fn start_with_initializer(
        &self,
        req: StartRequest,
        mut initialize: impl FnMut(
            &mut StartRequest,
            &mut TransitionContext,
        ) -> Result<LifecycleState, ChasmError>
        + Send,
    ) -> Result<StartOutcome, ChasmError> {
        let attempts = self.config.max_commit_retries.max(1);
        for _ in 0..attempts {
            // A failed pointer fence invalidates policy admission as well as the
            // create. Reload both the pointer and live root; the winner may have
            // our request id, or require an entirely different policy verdict.
            let mut req = req.clone();
            // Business-id reuse/conflict enforcement against the current run for this id
            // (`service/history/chasm_engine.go:1021-1097 @ v1.32.0`). The current-run
            // pointer is the authority; the run's *live* root — not the advisory pointer
            // status — decides live-vs-terminal, so a just-closed run is governed by the
            // reuse policy rather than the conflict policy.
            let expected_current = self
                .current_run(
                    &req.key.namespace_id,
                    req.archetype_id,
                    &req.key.business_id,
                )
                .await?;
            if let Some(current) = expected_current.as_ref() {
                let current_key = ExecutionKey::new(
                    req.key.namespace_id.clone(),
                    req.key.business_id.clone(),
                    current.run_id.clone(),
                );
                let current_root = self.read_root(&current_key).await?;
                let current_lifecycle = match current_root.as_ref() {
                    Some(root) => self.lifecycle_for_start(&current_key, req.archetype_id, root)?,
                    None => None,
                };
                let current_vt = current_root
                    .as_ref()
                    .map(|r| r.execution_vt)
                    .unwrap_or_default();
                let live = matches!(current_lifecycle, Some(LifecycleState::Running));
                // Idempotent retry: a Start carrying the same request id as the run that
                // created the current run returns that run unchanged, ahead of any policy
                // branch (`Fail/SecondStartWithSameRequestIdReturnsExistingRun @ v1.32.0`).
                let same_request_id = req
                    .request_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty() && id == current.request_id);

                let mut return_existing = same_request_id;
                if !same_request_id {
                    if live {
                        match req.policy.conflict {
                            BusinessIdConflictPolicy::Fail => {
                                return Err(already_started(current));
                            }
                            BusinessIdConflictPolicy::UseExisting => return_existing = true,
                            BusinessIdConflictPolicy::TerminateExisting => {
                                // The targeted release also answers Unimplemented here
                                // (`chasm_engine.go:1046-1047 @ v1.32.0`); the activity edge never
                                // maps a request to this variant, so it is unreachable in
                                // practice but kept faithful.
                                return Err(ChasmError::Unsupported(
                                    "ID Conflict Policy Terminate Existing is not yet supported"
                                        .to_owned(),
                                ));
                            }
                        }
                    } else {
                        match req.policy.reuse {
                            // Terminal current run: a fresh run is admitted (fall through).
                            BusinessIdReusePolicy::AllowDuplicate => {}
                            BusinessIdReusePolicy::AllowDuplicateFailedOnly => {
                                // Reject only if the terminal run completed *successfully*;
                                // a failed/canceled/terminated/timed-out run (mapped to
                                // `Failed`) may be retried (`chasm_engine.go:1077 @ v1.32.0`).
                                if matches!(current_lifecycle, Some(LifecycleState::Completed)) {
                                    return Err(already_started(current));
                                }
                            }
                            BusinessIdReusePolicy::RejectDuplicate => {
                                return Err(already_started(current));
                            }
                        }
                    }
                }

                if return_existing {
                    return Ok(StartOutcome {
                        reference: self.root_ref(
                            &current_key,
                            req.archetype_id,
                            current_vt,
                            current_vt,
                        ),
                        created: false,
                    });
                }
            }

            let (mut tree, baseline) = self.load_tree(&req.key).await?;
            if tree.node(ROOT_PATH).is_some() {
                self.check_current_run_collision(&req).await?;
                continue;
            }
            // A fresh run_id means the node tree is empty, so the Absent node fences
            // below also reject a same-(namespace, business, run) collision. The pointer
            // advance is co-transactional with the root-node create
            // (`activity-executions-first-class` Req 1, 2).
            // The initializer runs only after policy/idempotency admission and before
            // any write. Its state and tasks share the atomic root/pointer create, so
            // rejection or failed persistence cannot leave a half-initialized run.
            let mut ctx = TransitionContext::new(req.key.clone(), tree.execution_vt(), self.now());
            let lifecycle = initialize(&mut req, &mut ctx)?;
            tree.create_node(
                ROOT_PATH.to_vec(),
                req.archetype_id,
                Some(lifecycle),
                Some(req.data),
            )?;
            self.apply_context(&mut tree, &mut ctx)?;
            let committed_vt = next_vt(tree.execution_vt());
            let result = self.close_root(&mut tree, committed_vt, &ctx)?;
            let batch = node_writes(&baseline, &result);
            let current = CurrentRun {
                run_id: req.key.run_id.clone(),
                // The create request id pins id-reuse idempotency and the AlreadyStarted
                // `StartRequestId`; an absent originating id records as empty (no idempotency key).
                request_id: req.request_id.clone().unwrap_or_default(),
                status: lifecycle,
                vt_epoch: committed_vt,
            };
            match self
                .repo
                .persist_new_execution(&req.key, req.archetype_id, batch, current, expected_current)
                .await
                .map_err(|error| store_error("persist new execution", &error))?
            {
                NodePersistOutcome::Applied => {}
                NodePersistOutcome::Conflict { .. } => continue,
            }

            self.post_commit(
                &req.key,
                result,
                req.archetype_id,
                committed_vt,
                req.visibility,
            )
            .await?;
            return Ok(StartOutcome {
                reference: self.root_ref(&req.key, req.archetype_id, committed_vt, committed_vt),
                created: true,
            });
        }
        Err(ChasmError::RetriesExhausted { attempts })
    }
}

/// Build the typed already-started error from the current run, carrying its run id
/// and create request id so the edge can surface the targeted release's
/// `ActivityExecutionAlreadyStarted` with `RunId`/`StartRequestId`
/// (`chasm/lib/activity/handler.go:117 @ v1.32.0`). The message mirrors the
/// serviceerror's fixed text; the structured ids are the load-bearing detail.
fn already_started(current: &CurrentRun) -> ChasmError {
    ChasmError::BusinessIdAlreadyStarted {
        run_id: current.run_id.clone(),
        request_id: current.request_id.clone(),
        message: "activity execution already started".to_owned(),
    }
}

/// What a transition writes, each node fenced on the version it was loaded at.
fn node_writes(
    baseline: &HashMap<Vec<u8>, VersionedTransition>,
    result: &TransitionResult,
) -> Vec<NodeWrite> {
    result
        .dirty_nodes
        .iter()
        .map(|(path, node)| NodeWrite {
            encoded_path: path.clone(),
            node: node.clone(),
            expected: match baseline.get(path) {
                Some(vt) => ExpectedVersion::Vt(*vt),
                None => ExpectedVersion::Absent,
            },
        })
        .collect()
}

/// Compute the next execution VT: same failover version, transition count + 1. The
/// MVP keeps `namespace_failover_version` constant; namespace-failover bumps ride
/// the same clock when wired (Requirement 5.4).
fn next_vt(current: VersionedTransition) -> VersionedTransition {
    VersionedTransition::new(
        current.namespace_failover_version,
        current.transition_count + 1,
    )
}

/// Default logical clock: wall-clock Unix nanoseconds.
fn default_now_unix_nanos() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

#[async_trait]
impl Engine for ChasmEngine {
    async fn start_execution(&self, req: StartRequest) -> Result<StartOutcome, ChasmError> {
        self.start_with_initializer(req, |_, _| Ok(LifecycleState::Running))
            .await
    }

    async fn update_component(&self, mut req: UpdateRequest) -> Result<CommitOutcome, ChasmError> {
        let (mut tree, baseline) = self.load_tree(&req.key).await?;
        let visibility = req.visibility.take();
        let Some((result, outcome)) = self.apply_update(&mut tree, req, || self.now())? else {
            return Ok(CommitOutcome::Conflict);
        };
        let key = &outcome.reference.execution_key;
        match self.commit(key, &baseline, &result).await? {
            NodePersistOutcome::Applied => {}
            NodePersistOutcome::Conflict { .. } => return Ok(CommitOutcome::Conflict),
        }
        let archetype_id = outcome.reference.archetype_id;
        self.post_commit(key, result, archetype_id, outcome.execution_vt, visibility)
            .await?;
        Ok(CommitOutcome::Applied(outcome))
    }

    async fn read_component(&self, key: &ExecutionKey) -> Result<ReadOutcome, ChasmError> {
        self.read_root(key)
            .await?
            .ok_or(ChasmError::ExecutionNotFound)
    }

    async fn poll_component(&self, req: PollRequest) -> Result<ReadOutcome, ChasmError> {
        let notify = self.poller_notify(&req.key);
        let mut interval = first_reread_interval();
        let mut prompted = true;
        loop {
            // Register the wake future *before* checking state so a commit between
            // the check and the await is not a lost wakeup.
            let mut notified = std::pin::pin!(notify.notified());

            let read = self.read_component(&req.key);
            let read = if prompted {
                read.await
            } else {
                // A read can hang on a dead connection, and must not hide a commit of
                // this node meanwhile. Only a read that nothing asked for gives way, so
                // commits in quick succession can't keep a poll from ever reading.
                tokio::select! {
                    biased;
                    read = read => read,
                    () = &mut notified => {
                        prompted = true;
                        continue;
                    }
                }
            };
            match read {
                Ok(outcome)
                    if outcome.execution_vt.staleness_check(&req.since) == Staleness::Advanced =>
                {
                    return Ok(outcome);
                }
                Ok(_) => {}
                // Nothing asked for this read but the interval, so the caller must not
                // pay for its failure: a short outage of the store would otherwise end
                // waits that need nothing from it.
                Err(ChasmError::StoreUnavailable(_) | ChasmError::StoreAtCapacity) if !prompted => {
                }
                // A deleted execution never advances again. Its waiters learn that now,
                // not at their deadline (service/history/chasm_engine.go:707-744 @ v1.32.0).
                Err(error) => return Err(error),
            }
            prompted = tokio::time::timeout(interval, notified).await.is_ok();
            interval = POLL_REREAD_INTERVAL;
        }
    }

    async fn delete_execution(&self, key: &ExecutionKey) -> Result<(), ChasmError> {
        // The visibility record goes first, as in the reference (`DeleteWorkflowExecution`,
        // service/history/shard/context_impl.go:919-932 @ v1.32.0). Every other
        // publication can be rebuilt from the nodes, but this one can't once they are
        // gone. So a failure here fails the deletion while the caller can still repeat it.
        let attempts = self.config.max_commit_retries.max(1);
        for _ in 0..attempts {
            let (tree, _) = self.load_tree(key).await?;
            let root = tree.node(ROOT_PATH).map(|root| &root.metadata);
            if let Some(root) = root {
                let version = next_vt(tree.execution_vt());
                self.visibility
                    .delete(key, root.component_type_id, version)
                    .await
                    .map_err(|error| store_error("delete visibility record", &error))?;
            }
            // A transition that commits in between has the published version or a newer
            // one, and its own publication could replace the deletion. The fence keeps
            // the nodes then, and the next round publishes above that transition.
            let deleted = self
                .repo
                .delete_execution(key, root.map(|root| root.versioned_transition))
                .await
                .map_err(|error| store_error("delete execution", &error))?;
            if deleted == NodePersistOutcome::Applied {
                self.drop_timer(key);
                self.wake_pollers(key);
                return Ok(());
            }
        }
        Err(ChasmError::RetriesExhausted { attempts })
    }

    async fn notify_execution(
        &self,
        key: &ExecutionKey,
        _event: NotifyEvent,
    ) -> Result<(), ChasmError> {
        self.wake_pollers(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chasm::{
        TypedEngine,
        test_support::{self as ts, ConflictingStore, Reads, Root, Work},
    };
    use proptest::prelude::*;
    use prost::Message;
    use std::sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    };
    use tokeira_chasm::{BusinessIdPolicy, Task, TaskKind, task_type_id_for_fqn};
    use tokio::time::{Instant, sleep};

    #[test]
    fn a_later_component_form_is_retryable_without_reporting_damage() {
        let error = anyhow::Error::new(tokeira_storage::codec::UnknownStoredForm {
            kind: "component",
            found: 2,
        })
        .context("loading run-7");
        assert!(matches!(store_error("load execution", &error),
            ChasmError::Unavailable(message)
                if message == "stored data is not readable by this node, please retry"));
    }

    #[test]
    fn a_damaged_activity_is_retryable_without_disclosing_its_key() {
        let damaged = tokeira_storage::value_parts::join_optional(
            || "chasm_node.data of run run-7".to_owned(),
            None,
            Some(2),
            Vec::new(),
        )
        .unwrap_err();
        let error = anyhow::Error::new(damaged).context("loading run-7");
        assert!(matches!(store_error("load execution", &error),
            ChasmError::Unavailable(message) if message == "internal history service error"));
    }

    #[test]
    fn a_conflict_of_the_store_is_told_apart_from_its_failures() {
        let exhausted = ConflictsExhausted { write: "node" };
        assert!(matches!(
            store_error("load execution", &exhausted.into()),
            ChasmError::StoreConflict(_)
        ));
        assert!(matches!(
            store_error("load execution", &StorageClosed.into()),
            ChasmError::Unavailable(_)
        ));
        assert!(matches!(
            store_error("load execution", &PersistenceCapacityExhausted.into()),
            ChasmError::StoreAtCapacity
        ));
        assert!(matches!(
            store_error("load execution", &anyhow::anyhow!("no route to host")),
            ChasmError::Internal(message) if message == "load execution: no route to host"
        ));
    }

    /// Like an executor that never returns.
    struct Hangs;

    #[async_trait]
    impl DispatchSink for Hangs {
        async fn dispatch(&self, _: &ExecutionKey, _: Vec<DispatchableTask>) -> anyhow::Result<()> {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_call_wakes_before_the_effects_of_the_commit() {
        let repo = Arc::new(ConflictingStore::default());
        let engine = ts::engine(repo, Arc::new(AtomicI64::new(0)), Arc::new(Hangs));
        let key = ts::key(0);
        let reference = ts::start(&engine, key.clone()).await;
        let since = reference.execution_versioned_transition;
        let work = [Work::<true>::default()];
        let began = Instant::now();
        let outcome = tokio::select! {
            biased;
            outcome = engine.poll_component(PollRequest { key, since }) => outcome.unwrap(),
            () = ts::stage(&engine, &reference, &work) => {
                unreachable!("its effect never ends")
            }
        };
        assert_eq!(
            outcome.execution_vt.staleness_check(&since),
            Staleness::Advanced
        );
        assert_eq!(began.elapsed(), Duration::ZERO);
    }

    /// Two nodes on one store, and an execution that both know.
    async fn two_nodes() -> (Arc<ConflictingStore>, [Arc<ChasmEngine>; 2], ComponentRef) {
        let repo = Arc::new(ConflictingStore::default());
        let node = || ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
        let nodes = [node(), node()];
        let reference = ts::start(&nodes[0], ts::key(0)).await;
        (repo, nodes, reference)
    }

    async fn commit(engine: &Arc<ChasmEngine>, reference: &ComponentRef) {
        ts::stage(engine, reference, &[Work::<true>::default()]).await;
    }

    /// The execution's next state after `since`, and how long the call waited for it.
    async fn next_state(
        engine: &ChasmEngine,
        since: VersionedTransition,
    ) -> (Result<ReadOutcome, ChasmError>, Duration) {
        let began = Instant::now();
        let request = PollRequest {
            key: ts::key(0),
            since,
        };
        (engine.poll_component(request).await, began.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn polls_that_began_together_find_the_work_of_another_node_apart() {
        let (_, [node, other], reference) = two_nodes().await;
        let since = reference.execution_versioned_transition;
        let mut polls = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let node = node.clone();
            polls.spawn(async move { next_state(&node, since).await });
        }
        // Every poll has begun by then.
        sleep(Duration::from_millis(1)).await;
        commit(&other, &reference).await;

        let first_read = Duration::from_secs(5)..=Duration::from_secs(10);
        let mut seconds = std::collections::BTreeSet::new();
        for (outcome, elapsed) in polls.join_all().await {
            outcome.unwrap();
            assert!(first_read.contains(&elapsed), "{elapsed:?}");
            seconds.insert(elapsed.as_secs());
        }
        assert!(seconds.len() >= 4, "they read only after {seconds:?} s");
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_learns_of_a_deletion_by_another_node() {
        let (_, [node, other], reference) = two_nodes().await;
        let since = reference.execution_versioned_transition;
        let target = ts::key(0);
        let ((outcome, elapsed), deleted) =
            tokio::join!(next_state(&node, since), other.delete_execution(&target));
        deleted.unwrap();
        assert!(matches!(outcome, Err(ChasmError::ExecutionNotFound)));
        assert!(elapsed <= Duration::from_secs(10), "{elapsed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_read_after_a_wake_up_can_fail_a_poll() {
        let (repo, [node, other], reference) = two_nodes().await;
        let since = reference.execution_versioned_transition;
        let troubles = async {
            sleep(Duration::from_secs(1)).await;
            *repo.reads.lock().unwrap() = Reads::Refused;
            // The first read without a wake-up has come and gone, the second not.
            sleep(Duration::from_secs(11)).await;
            *repo.reads.lock().unwrap() = Reads::Answered;
            commit(&other, &reference).await;
        };
        let ((outcome, elapsed), ()) = tokio::join!(next_state(&node, since), troubles);
        assert!((15..=20).contains(&elapsed.as_secs()), "{elapsed:?}");

        let since = outcome.unwrap().execution_vt;
        let target = ts::key(0);
        let wake = async {
            *repo.reads.lock().unwrap() = Reads::Refused;
            node.notify_execution(&target, NotifyEvent::Generic).await
        };
        let ((outcome, elapsed), woken) = tokio::join!(next_state(&node, since), wake);
        woken.unwrap();
        assert!(matches!(outcome, Err(ChasmError::StoreAtCapacity)));
        assert_eq!(elapsed, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wake_up_replaces_a_read_that_hangs() {
        let (repo, [node, _], reference) = two_nodes().await;
        let since = reference.execution_versioned_transition;
        let work = async {
            sleep(Duration::from_secs(1)).await;
            *repo.reads.lock().unwrap() = Reads::Unanswered;
            sleep(Duration::from_secs(11)).await;
            *repo.reads.lock().unwrap() = Reads::Answered;
            commit(&node, &reference).await;
        };
        let patience = Duration::from_secs(29);
        let wait = tokio::time::timeout(patience, next_state(&node, since));
        let (answer, ()) = tokio::join!(wait, work);
        let (outcome, elapsed) = answer.expect("the poll hears of the commit");
        outcome.unwrap();
        assert_eq!(elapsed, Duration::from_secs(12));
    }

    #[tokio::test]
    async fn generic_paths_reject_closed_roots_with_held_work_but_ignore_stale_delivery() {
        let repo = Arc::new(ConflictingStore::default());
        let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
        let key = ts::key(0);
        let reference = ts::start(&engine, key.clone()).await;
        ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
        ts::stage(
            &engine,
            &reference,
            &[Work::<false> {
                deadline: 1,
                ..Default::default()
            }],
        )
        .await;
        let mut root = engine.root_node(&key).await.unwrap().unwrap();
        let task = root.metadata.outbox.side_effect_tasks[0].clone();
        let expected = ExpectedVersion::Vt(root.metadata.versioned_transition);
        root.metadata.lifecycle_state = Some(LifecycleState::Completed);
        assert_eq!(
            repo.persist_dirty(
                &key,
                vec![NodeWrite {
                    encoded_path: ROOT_PATH.to_vec(),
                    node: root.clone(),
                    expected
                }]
            )
            .await
            .unwrap(),
            NodePersistOutcome::Applied
        );
        let outcome = TaskOutcome::Completed {
            payload: Vec::new(),
        };
        assert!(matches!(
            engine
                .apply_side_effect_outcome(&key, task.task_type_id, task.id, outcome.clone())
                .await,
            Err(ChasmError::ExecutionClosed)
        ));
        assert!(matches!(
            engine.execute_due_pure_tasks(&key, 1).await,
            Err(ChasmError::ExecutionClosed)
        ));
        let mut stale = task.id;
        stale.offset += 100;
        assert_eq!(
            engine
                .apply_side_effect_outcome(&key, task.task_type_id, stale, outcome)
                .await
                .unwrap(),
            OutcomeApplied::NotHeld
        );
        assert_eq!(engine.root_node(&key).await.unwrap().unwrap(), root);
    }

    #[tokio::test]
    async fn reused_run_id_conflicts_but_a_current_collision_reloads() {
        let repo = Arc::new(ConflictingStore::default());
        let engine = ts::engine(repo, Arc::new(AtomicI64::new(0)), ts::sink());
        let key = ts::key(0);
        let first = ts::start(&engine, key.clone()).await;
        TypedEngine::<Root>::new(engine.clone())
            .update(&first, |root, _| {
                root.data.closed = true;
                Ok(())
            })
            .await
            .unwrap();
        let next = ExecutionKey::new(&key.namespace_id, &key.business_id, "next");
        let winner = TypedEngine::<Root>::new(engine.clone())
            .start(
                next.clone(),
                ts::Data::default(),
                Some("winner".into()),
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap();
        TypedEngine::<Root>::new(engine.clone())
            .update(&winner.reference, |root, _| {
                root.data.closed = true;
                Ok(())
            })
            .await
            .unwrap();
        let error = TypedEngine::<Root>::new(engine.clone())
            .start(
                key.clone(),
                ts::Data::default(),
                Some("new-request".into()),
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, ChasmError::BusinessIdConflict(message) if message.contains(&key.run_id) && message.contains(&key.business_id))
        );
        let request = StartRequest {
            key: next.clone(),
            archetype_id: winner.reference.archetype_id,
            data: Vec::new(),
            request_id: Some("winner".into()),
            policy: BusinessIdPolicy::default(),
            visibility: None,
        };
        engine.check_current_run_collision(&request).await.unwrap();
        let repeated = engine.start_execution(request).await.unwrap();
        assert!(!repeated.created);
        assert_eq!(repeated.reference.execution_key, next);
    }

    /// A sink that fails its next deletions, and lets a transition of the execution
    /// commit right after the first deletion that it takes.
    #[derive(Default)]
    struct BusySink {
        collected: CollectingVisibilitySink,
        failures: AtomicUsize,
        transition: Mutex<Option<(Arc<ChasmEngine>, ComponentRef)>>,
    }

    #[async_trait]
    impl VisibilitySink for BusySink {
        async fn record(
            &self,
            key: &ExecutionKey,
            archetype_id: u32,
            version: VersionedTransition,
            snapshot: VisibilitySnapshot,
        ) -> anyhow::Result<()> {
            self.collected
                .record(key, archetype_id, version, snapshot)
                .await
        }

        async fn delete(
            &self,
            key: &ExecutionKey,
            archetype_id: u32,
            version: VersionedTransition,
        ) -> anyhow::Result<()> {
            let failures = self.failures.load(Ordering::SeqCst);
            if failures > 0 {
                self.failures.store(failures - 1, Ordering::SeqCst);
                anyhow::bail!("the visibility store is unavailable");
            }
            self.collected.delete(key, archetype_id, version).await?;
            let transition = self.transition.lock().unwrap().take();
            if let Some((engine, reference)) = transition {
                ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_deletion_is_published_first_and_above_every_transition() {
        let sink = Arc::new(BusySink::default());
        let engine = Arc::new(ChasmEngine::new(
            Arc::new(ConflictingStore::default()),
            ts::registry(),
            ts::sink(),
            sink.clone(),
        ));
        let key = ts::key(0);
        let reference = ts::start(&engine, key.clone()).await;
        let started = engine.read_component(&key).await.unwrap().execution_vt;

        // An execution that lists would go on showing is not deleted.
        sink.failures.store(1, Ordering::SeqCst);
        let error = engine.delete_execution(&key).await.unwrap_err();
        assert!(matches!(error, ChasmError::Internal(_)));
        engine.read_component(&key).await.unwrap();

        *sink.transition.lock().unwrap() = Some((engine.clone(), reference));
        engine.delete_execution(&key).await.unwrap();
        assert!(matches!(
            engine.read_component(&key).await,
            Err(ChasmError::ExecutionNotFound)
        ));
        // The transition in between took the version of the first publication.
        let first = next_vt(started);
        assert_eq!(
            *sink.collected.deleted.lock().unwrap(),
            [(key.clone(), first), (key, next_vt(first))]
        );
    }

    #[tokio::test]
    async fn atomic_start_retries_pristine_input_and_stops_at_bound() {
        for conflicts in [1, 3] {
            let repo = Arc::new(ConflictingStore::default());
            repo.create_conflicts.store(conflicts, Ordering::SeqCst);
            let dispatch = Arc::new(CollectingDispatchSink::default());
            let engine = Arc::new(
                ChasmEngine::new(
                    repo.clone(),
                    ts::registry(),
                    dispatch.clone(),
                    Arc::new(NoopVisibilitySink),
                )
                .with_config(ChasmEngineConfig {
                    max_commit_retries: 3,
                }),
            );
            let mut calls = 0;
            let outcome = TypedEngine::<Root>::new(engine.clone())
                .start_with(
                    ts::key(0),
                    ts::Data::default(),
                    Some("request".into()),
                    BusinessIdPolicy::default(),
                    |component, ctx| {
                        calls += 1;
                        assert!(component.data.pure.is_empty());
                        component.data.pure.push(7);
                        ctx.add_task(
                            TaskKind::SideEffect,
                            task_type_id_for_fqn(Work::<true>::FQN),
                            Work::<true> {
                                token: 7,
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            None,
                        )
                    },
                )
                .await;
            if conflicts == 1 {
                assert!(outcome.unwrap().created);
                assert_eq!(calls, 2);
                assert_eq!(dispatch.dispatched.lock().unwrap().len(), 1);
            } else {
                assert!(matches!(
                    outcome,
                    Err(ChasmError::RetriesExhausted { attempts: 3 })
                ));
                assert_eq!(calls, 3);
                assert!(repo.load_execution(&ts::key(0)).await.unwrap().is_empty());
                assert!(dispatch.dispatched.lock().unwrap().is_empty());
            }
        }
    }

    // Feature: chasm-extension-archetypes, Property 6: outcome application fence
    // Only a held task can apply; conflicts, repeats and after-drop deliveries are inert.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn outcomes_apply_once_under_conflicts(count in 1usize..8, deliveries in prop::collection::vec((0u8..6, any::<u8>(), 0usize..20), 1..40)) {
            ts::runtime().block_on(async {
                let repo = Arc::new(ConflictingStore::default());
                let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
                let key = ts::key(0);
                let reference = ts::start(&engine, key.clone()).await;
                let tasks: Vec<_> = (0..count).map(|i| Work::<true> { token: i as u32, ..Default::default() }).collect();
                ts::stage(&engine, &reference, &tasks).await;
                let root = engine.root_node(&key).await.unwrap().unwrap();
                let ids: Vec<_> = root.metadata.outbox.side_effect_tasks.iter().map(|t| t.id).collect();
                let mut held = vec![true; count];
                let mut expected = Vec::new();
                let task_type = task_type_id_for_fqn(Work::<true>::FQN);
                for (action, index, conflicts) in deliveries {
                    let index = usize::from(index) % count;
                    if action == 3 {
                        repo.conflicts.store(0, Ordering::SeqCst);
                        TypedEngine::<Root>::new(engine.clone()).update(&reference, |_, ctx| { ctx.resolve_task(ids[index]); Ok(()) }).await.unwrap();
                        held[index] = false;
                        continue;
                    }
                    let before = repo.load_execution(&key).await.unwrap();
                    repo.conflicts.store(conflicts, Ordering::SeqCst);
                    let target = if action == 4 { ts::key(999) } else { key.clone() };
                    let kind = if action == 5 { 999 } else { task_type };
                    let result = engine.apply_side_effect_outcome(&target, kind, ids[index], TaskOutcome::Completed { payload: vec![1] }).await;
                    let applied = action < 3 && held[index] && conflicts < 16;
                    if applied {
                        prop_assert!(matches!(result, Ok(OutcomeApplied::Applied(_))));
                        held[index] = false;
                        expected.push(index as u32);
                    } else {
                        if action == 4 { prop_assert_eq!(result.unwrap(), OutcomeApplied::ExecutionMissing); }
                        else if action == 5 || !held[index] { prop_assert_eq!(result.unwrap(), OutcomeApplied::NotHeld); }
                        else { prop_assert!(matches!(result, Err(ChasmError::RetriesExhausted { .. })), "retry bound"); }
                        prop_assert_eq!(repo.load_execution(&key).await.unwrap(), before);
                    }
                    prop_assert_eq!(ts::data(&engine, &key).await.outcomes, expected.clone());
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test]
    async fn unregistered_task_aborts_root_change_and_resolution() {
        let repo = Arc::new(ConflictingStore::default());
        let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
        let key = ts::key(0);
        let reference = ts::start(&engine, key.clone()).await;
        ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
        let before = repo.load_execution(&key).await.unwrap();
        let id = before[0].1.metadata.outbox.side_effect_tasks[0].id;
        let result = TypedEngine::<Root>::new(engine.clone())
            .update(&reference, |root, ctx| {
                root.data.outcomes.push(100);
                ctx.resolve_task(id);
                ctx.add_task(tokeira_chasm::TaskKind::SideEffect, 999, vec![], None)
            })
            .await;
        assert!(matches!(
            result,
            Err(ChasmError::UnknownTaskType {
                task_type_id: 999,
                ..
            })
        ));
        assert_eq!(repo.load_execution(&key).await.unwrap(), before);
    }

    #[tokio::test]
    async fn generic_handlers_close_roots_without_visibility() {
        for effect in [false, true] {
            let repo = Arc::new(ConflictingStore::default());
            let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
            let key = ts::key(0);
            let reference = ts::start(&engine, key.clone()).await;
            TypedEngine::<Root>::new(engine.clone())
                .update(&reference, |root, _| {
                    root.data.hidden = true;
                    Ok(())
                })
                .await
                .unwrap();
            if effect {
                ts::stage(
                    &engine,
                    &reference,
                    &[Work::<true> {
                        close: true,
                        ..Default::default()
                    }],
                )
                .await;
                let task = engine
                    .root_node(&key)
                    .await
                    .unwrap()
                    .unwrap()
                    .metadata
                    .outbox
                    .side_effect_tasks[0]
                    .clone();
                let result = engine
                    .apply_side_effect_outcome(
                        &key,
                        task.task_type_id,
                        task.id,
                        TaskOutcome::Terminated,
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    OutcomeApplied::Applied(UpdateOutcome { closed: true, .. })
                ));
            } else {
                ts::stage(
                    &engine,
                    &reference,
                    &[Work::<false> {
                        deadline: 1,
                        close: true,
                        ..Default::default()
                    }],
                )
                .await;
                let left = engine.execute_due_pure_tasks(&key, 1).await.unwrap();
                let root = engine.root_node(&key).await.unwrap().unwrap();
                assert_eq!(left, Some((root.metadata.versioned_transition, None)));
            }
            let root = engine.root_node(&key).await.unwrap().unwrap();
            assert_eq!(
                root.metadata.lifecycle_state,
                Some(LifecycleState::Completed)
            );
            assert!(root.metadata.outbox.is_empty());
        }
    }

    #[tokio::test]
    async fn handler_errors_roll_back_the_whole_batch() {
        let repo = Arc::new(ConflictingStore::default());
        let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(0)), ts::sink());
        let key = ts::key(0);
        let reference = ts::start(&engine, key.clone()).await;
        ts::stage(
            &engine,
            &reference,
            &[
                Work::<false> {
                    token: 1,
                    deadline: 1,
                    ..Default::default()
                },
                Work::<false> {
                    token: 2,
                    deadline: 2,
                    fail: true,
                    ..Default::default()
                },
            ],
        )
        .await;
        ts::stage(
            &engine,
            &reference,
            &[Work::<true> {
                fail: true,
                ..Default::default()
            }],
        )
        .await;
        let before = repo.load_execution(&key).await.unwrap();
        assert!(engine.execute_due_pure_tasks(&key, 2).await.is_err());
        assert_eq!(repo.load_execution(&key).await.unwrap(), before);
        let task = &before[0].1.metadata.outbox.side_effect_tasks[0];
        assert!(
            engine
                .apply_side_effect_outcome(
                    &key,
                    task.task_type_id,
                    task.id,
                    TaskOutcome::Terminated
                )
                .await
                .is_err()
        );
        assert_eq!(repo.load_execution(&key).await.unwrap(), before);
    }
}

#[cfg(test)]
mod timer_tests {
    use std::sync::atomic::AtomicI64;

    use async_trait::async_trait;
    use tokeira_chasm::{Component as _, archetype_id_for_fqn};
    use tokeira_storage::InMemoryChasmNodeStore;

    use super::*;
    use crate::chasm::{
        ChasmTimerSweeper, TimeoutEvaluator,
        test_support::{self as ts, Root},
    };

    const VERSION: VersionedTransition = VersionedTransition::new(0, 1);

    /// Sees the state from before the end of an execution, which comes before it has answered.
    struct SeesTheOldState(Arc<ChasmEngine>);

    #[async_trait]
    impl TimeoutEvaluator for SeesTheOldState {
        async fn evaluate_timeouts(
            &self,
            key: &ExecutionKey,
            _: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            self.0.drop_timer(key);
            Ok(Some((VERSION, None)))
        }
    }

    #[tokio::test]
    async fn an_execution_that_ends_during_a_sweep_keeps_no_entry() {
        let engine = ts::engine(
            Arc::new(InMemoryChasmNodeStore::new()),
            Arc::new(AtomicI64::new(5)),
            ts::sink(),
        );
        let key = ts::key(0);
        ts::start(&engine, key.clone()).await;
        ts::arm(&engine, &key, 5);
        let sweeper = ChasmTimerSweeper::new(engine.clone()).with_evaluator(
            archetype_id_for_fqn(Root::FQN),
            Arc::new(SeesTheOldState(engine.clone())),
        );
        assert_eq!(sweeper.sweep_once().await, 1);
        assert!(engine.timers.lock().unwrap().is_empty());
    }

    // The store doesn't have this one any more.
    #[tokio::test]
    async fn a_deadline_armed_after_the_end_goes_when_it_is_due() {
        let engine = ts::engine(
            Arc::new(InMemoryChasmNodeStore::new()),
            Arc::new(AtomicI64::new(5)),
            ts::sink(),
        );
        assert!(engine.arm_timer(&ts::key(0), VERSION, Some(5)));
        assert_eq!(ChasmTimerSweeper::new(engine.clone()).sweep_once().await, 1);
        assert!(engine.timers.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod hint_tests {
    use super::*;
    use crate::chasm::test_support as ts;
    use std::sync::atomic::AtomicI64;
    use tokeira_storage::test_hooks::{Hint, HintDelivery, TaskKey, in_task};

    #[derive(Debug, Default)]
    struct Gate(std::sync::Mutex<Vec<(Hint, HintDelivery)>>);
    impl HintGate for Gate {
        fn send(&self, hint: Hint, delivery: HintDelivery) {
            self.0.lock().unwrap().push((hint, delivery));
        }
    }

    #[tokio::test]
    async fn chasm_hints_name_the_execution_for_deadlines_and_pollers() {
        let engine = ts::engine(
            Arc::new(ts::ConflictingStore::default()),
            Arc::new(AtomicI64::new(0)),
            ts::sink(),
        );
        let gate = Arc::new(Gate::default());
        let engine = Arc::try_unwrap(engine)
            .unwrap()
            .with_hint_gate(Some(gate.clone()));
        let key = ts::key(0);
        let _wake = engine.poller_notify(&key);
        in_task(TaskKey::root("commit"), async {
            engine.arm_timer(&key, VersionedTransition::new(0, 1), Some(1));
            engine.wake_pollers(&key);
        })
        .await;
        let hints = gate.0.lock().unwrap();
        assert_eq!(hints.len(), 2);
        assert_eq!(hints[0].0.kind, "chasm_deadline");
        assert_eq!(hints[1].0.kind, "chasm_execution_wait");
        assert_eq!(hints[0].0.work, hints[1].0.work);
        assert_eq!(
            hints[0].0.work,
            vec![ResourceKey::Named {
                domain: "chasm-execution".into(),
                key: format!("{}/{}/{}", key.namespace_id, key.business_id, key.run_id)
            }]
        );
    }
}
