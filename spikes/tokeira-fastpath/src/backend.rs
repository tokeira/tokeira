//! The fast-path backend: workflow runs as [`WorkflowRun`] components on a CHASM
//! engine over a [`DurableNodeStore`], with the matching, polling and reads the
//! edge needs.
//!
//! It answers what the existing runtime answers for the stage 1 surface (start,
//! signal, workflow-task poll/complete/fail, activity poll/complete/fail) and
//! serves the reads the edge makes for those runs (state, history, current run).
//! [`crate::route`] puts it behind the edge's existing seams, per namespace.
//!
//! **Matching is disposable.** Dispatch tasks reach a per-queue in-memory list
//! through the engine's side-effect executors, after commit. Losing the lists
//! loses no work: the committed outbox still holds every dispatch, and
//! [`OutboxRebuildScanner`] delivers it again after a restart. A list may hold an
//! entry that is stale (its task already started, or superseded); starting it is
//! a fenced transition the kernel refuses, and the poll moves on.
//!
//! **What the fast path strips.** A completion's sticky attributes, its eager
//! activity starts and its inline successor request, and a start's eager
//! execution, are dropped before the kernel sees them, so every workflow task and
//! activity goes through dispatch and the worker always gets full history. Eager
//! activity execution is off by default in v1.31.0
//! (`system.enableActivityEagerExecution`); stripping sticky affinity is a
//! deliberate deviation, recorded in the crate README. With nothing ever on a
//! sticky queue, a sticky poll is served from its normal queue (see the route).

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow, bail};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component, ComponentRef, ExecutionKey, MutableContext, Registry,
    ScheduledTask, Task, archetype_id_for_fqn,
};
use tokeira_edge::HistoryWaitRegistry;
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartMode, ActivityStartRequest, Command,
    ContinueAsNewAdvicePolicy, HistoryEvent, HistoryEventKind, Reject, SignalRequest, StartRequest,
    StartWorkflowTaskRequest, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState,
    WorkflowTaskCompletedRequest, WorkflowTaskFailedCause, WorkflowTaskFailedRequest,
    merge_priority,
};
use tokeira_runtime::{
    ActivityTaskNotFound, KernelRejected, MutationMetadata, StartRejectReason, StartWorkflowResult,
    StartedActivityTask, StartedWorkflowTask,
    chasm::{
        ChasmEngine, ChasmTimerSweeper, DispatchMultiplexer, NoopVisibilitySink,
        OutboxRebuildScanner, SideEffectExecutor, TypedEngine,
    },
    retry::ActivityFailure,
};
use tokeira_storage::ChasmNodeRepository;
use tokeira_types::{
    ActivityTaskToken, EventPrincipal, ExecutionStatus, LogicalTaskSeq, NamespaceId, Payload,
    Payloads, QueueKey, RequestContext, RunId, RunKey, ShardEpoch, TaskKind, Uuid, WorkerIdentity,
    WorkerTaskClass, WorkerTaskOrigin, WorkflowId, WorkflowTaskToken,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{
    DurableNodeStore, FaultPlan, Log, ReplayReport, StoreConfig,
    workflow::{
        ActivityDispatch, FailOutcome, FastPathLibrary, WorkflowError, WorkflowRun,
        WorkflowTaskDispatch, activity_dispatch_type, workflow_task_dispatch_type,
    },
};

/// The shard epoch every fast-path token carries. One process owns the whole log
/// (the log's primary key fences a second one), so there is no shard ownership
/// to move and no epoch to advance.
const EPOCH: ShardEpoch = ShardEpoch::ZERO;

/// How the backend is set up.
#[derive(Debug, Clone)]
pub struct FastPathConfig {
    /// The namespaces whose workflows run on the fast path.
    pub namespaces: Vec<NamespaceId>,
    /// The sweeper's reconciliation backstop. Timers fire at their deadlines; this
    /// only bounds how late a failed evaluation is retried. It reads memory only.
    pub sweep_interval: Duration,
    /// The durable store's tuning.
    pub store: StoreConfig,
}

impl FastPathConfig {
    /// Defaults for `namespaces`.
    pub fn new(namespaces: Vec<NamespaceId>) -> Self {
        Self {
            namespaces,
            sweep_interval: Duration::from_secs(1),
            store: StoreConfig::default(),
        }
    }
}

/// A queue: one namespace's task queue of one kind. Worker versioning is out of
/// the spike's scope, so deployment and build id do not partition queues.
type QueueId = (NamespaceId, String, TaskKind);

#[derive(Debug, Clone)]
enum Entry {
    Workflow {
        key: ExecutionKey,
        logical_seq: u64,
    },
    Activity {
        key: ExecutionKey,
        activity_id: String,
        attempt: u32,
        stamp: u64,
    },
}

#[derive(Debug, Default)]
struct Queue {
    entries: Mutex<VecDeque<Entry>>,
    // `notify_one` stores a permit when nobody waits, so a push between a
    // poller's empty check and its wait still wakes it.
    ready: Notify,
    /// Polls waiting on this queue right now, for the stall report.
    waiting: AtomicUsize,
}

/// One poll waiting on a queue (or one task start), for as long as this value lives.
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// In-memory task lists with long-poll waiters. See the module documentation.
#[derive(Debug, Default)]
struct Matching {
    queues: Mutex<HashMap<QueueId, Arc<Queue>>>,
}

impl Matching {
    fn queue(&self, id: &QueueId) -> Arc<Queue> {
        self.queues
            .lock()
            .expect("matching lock poisoned")
            .entry(id.clone())
            .or_default()
            .clone()
    }

    fn push(&self, id: &QueueId, entry: Entry) {
        let queue = self.queue(id);
        queue
            .entries
            .lock()
            .expect("queue lock poisoned")
            .push_back(entry);
        queue.ready.notify_one();
    }

    /// Put back an entry a poll took but could not start, ahead of the others.
    fn unpop(&self, id: &QueueId, entry: Entry) {
        let queue = self.queue(id);
        queue
            .entries
            .lock()
            .expect("queue lock poisoned")
            .push_front(entry);
        queue.ready.notify_one();
    }

    async fn pop(&self, id: &QueueId, deadline: tokio::time::Instant) -> Option<Entry> {
        let queue = self.queue(id);
        loop {
            // One guard for the take and the emptiness check: an `if let` keeps its
            // scrutinee's guard alive through the body, so locking again there
            // would deadlock on this same mutex.
            let (taken, more) = {
                let mut entries = queue.entries.lock().expect("queue lock poisoned");
                let taken = entries.pop_front();
                (taken, !entries.is_empty())
            };
            if let Some(entry) = taken {
                // Pass the wake on: another entry may be waiting for another poller.
                if more {
                    queue.ready.notify_one();
                }
                return Some(entry);
            }
            // Counted through a guard: a poll whose client goes away is dropped
            // mid-wait, and must leave the count as it found it.
            let _waiting = Waiting::new(&queue.waiting);
            if tokio::time::timeout_at(deadline, queue.ready.notified())
                .await
                .is_err()
            {
                return None;
            }
        }
    }
}

fn namespace_of(key: &ExecutionKey) -> Result<NamespaceId> {
    Ok(NamespaceId(
        Uuid::parse_str(&key.namespace_id).context("fast-path execution key namespace")?,
    ))
}

fn execution_key(
    namespace_id: NamespaceId,
    workflow_id: &WorkflowId,
    run_id: RunId,
) -> ExecutionKey {
    ExecutionKey::new(
        namespace_id.0.to_string(),
        workflow_id.0.clone(),
        run_id.0.to_string(),
    )
}

fn reference(key: &ExecutionKey) -> ComponentRef {
    ComponentRef::new(
        key.clone(),
        archetype_id_for_fqn(WorkflowRun::FQN),
        Default::default(),
        Vec::new(),
        Default::default(),
    )
}

fn at(nanos: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

/// Hands a committed workflow-task dispatch to matching, and wakes history
/// long-polls on the run (see [`WorkflowTaskDispatch::last_event_id`]).
struct WorkflowTaskExecutor {
    matching: Arc<Matching>,
    waits: HistoryWaitRegistry,
}

#[async_trait]
impl SideEffectExecutor for WorkflowTaskExecutor {
    fn task_type_id(&self) -> u32 {
        workflow_task_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let dispatch = WorkflowTaskDispatch::decode(&task.payload)?;
        self.waits
            .notify(dispatch.run_key, dispatch.last_event_id)
            .await;
        self.matching.push(
            &(namespace_of(key)?, dispatch.task_queue, TaskKind::Workflow),
            Entry::Workflow {
                key: key.clone(),
                logical_seq: dispatch.logical_seq,
            },
        );
        Ok(())
    }
}

/// Hands a committed activity dispatch to matching.
struct ActivityExecutor {
    matching: Arc<Matching>,
}

#[async_trait]
impl SideEffectExecutor for ActivityExecutor {
    fn task_type_id(&self) -> u32 {
        activity_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let dispatch = ActivityDispatch::decode(&task.payload)?;
        self.matching.push(
            &(namespace_of(key)?, dispatch.task_queue, TaskKind::Activity),
            Entry::Activity {
                key: key.clone(),
                activity_id: dispatch.activity_id,
                attempt: dispatch.attempt,
                stamp: dispatch.stamp,
            },
        );
        Ok(())
    }
}

/// Why a transition did not commit, kept apart from the engine's error so the
/// edge receives the same typed errors the existing runtime returns.
enum Refusal {
    Kernel(Reject),
    NotFound(&'static str),
}

/// The fast-path backend.
pub struct FastPath {
    store: Arc<DurableNodeStore>,
    engine: Arc<ChasmEngine>,
    typed: TypedEngine<WorkflowRun>,
    matching: Arc<Matching>,
    /// Every fast-path run, by run key. The edge addresses runs by key; the engine
    /// by execution key. Rebuilt from memory at open.
    runs: RwLock<HashMap<RunKey, ExecutionKey>>,
    namespaces: HashSet<NamespaceId>,
    waits: HistoryWaitRegistry,
    cancel: CancellationToken,
    /// Task starts handed off by a poll and not yet finished, for the stall report.
    starting: AtomicUsize,
}

impl std::fmt::Debug for FastPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FastPath")
            .field("namespaces", &self.namespaces)
            .finish_non_exhaustive()
    }
}

impl Drop for FastPath {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl FastPath {
    /// Replay `log`, rebuild the run index, timers and dispatch from what it
    /// held, and start the sweeper. `waits` is the edge's history wait registry.
    pub async fn open(
        log: Arc<dyn Log>,
        faults: Arc<FaultPlan>,
        config: FastPathConfig,
        waits: HistoryWaitRegistry,
    ) -> Result<(Arc<Self>, ReplayReport)> {
        let (store, report) = DurableNodeStore::open(log, faults, config.store.clone()).await?;
        let store = Arc::new(store);
        let mut registry = Registry::builder();
        registry
            .register_library::<FastPathLibrary>()
            .map_err(|e| anyhow!("register the fast-path library: {e:?}"))?;
        let matching = Arc::new(Matching::default());
        let mux = Arc::new(DispatchMultiplexer::default());
        mux.register(Arc::new(WorkflowTaskExecutor {
            matching: matching.clone(),
            waits: waits.clone(),
        }))
        .map_err(|e| anyhow!("register the workflow-task executor: {e:?}"))?;
        mux.register(Arc::new(ActivityExecutor {
            matching: matching.clone(),
        }))
        .map_err(|e| anyhow!("register the activity executor: {e:?}"))?;
        let nodes: Arc<dyn ChasmNodeRepository> = store.clone();
        let engine = Arc::new(ChasmEngine::new(
            nodes.clone(),
            Arc::new(registry.build()),
            mux.clone(),
            // List and count are out of scope: nothing is projected.
            Arc::new(NoopVisibilitySink),
        ));
        let typed = TypedEngine::new(engine.clone());

        let mut runs = HashMap::new();
        for (key, _) in store.memory().scan_executions().await? {
            let run_key = typed
                .read(&reference(&key), |c: &WorkflowRun, _| c.run_key())
                .await
                .map_err(|e| anyhow!("read the run key of {key:?}: {e:?}"))?;
            runs.insert(run_key, key);
        }
        OutboxRebuildScanner::new(nodes, engine.clone(), mux)
            .rebuild_once()
            .await
            .context("rebuild dispatch and timers from the replayed log")?;

        let cancel = CancellationToken::new();
        let sweeper = ChasmTimerSweeper::new(engine.clone());
        let sweep_cancel = cancel.clone();
        let interval = config.sweep_interval;
        tokio::spawn(async move { sweeper.run(interval, sweep_cancel).await });

        Ok((
            Arc::new(Self {
                store,
                engine,
                typed,
                matching,
                runs: RwLock::new(runs),
                namespaces: config.namespaces.into_iter().collect(),
                waits,
                cancel,
                starting: AtomicUsize::new(0),
            }),
            report,
        ))
    }

    /// Whether `namespace_id`'s workflows run here.
    pub fn owns_namespace(&self, namespace_id: NamespaceId) -> bool {
        self.namespaces.contains(&namespace_id)
    }

    /// Whether `run_key` is a fast-path run.
    pub fn owns_run(&self, run_key: RunKey) -> bool {
        self.runs
            .read()
            .expect("run index poisoned")
            .contains_key(&run_key)
    }

    /// The durable store, for its statistics.
    pub fn store(&self) -> &DurableNodeStore {
        &self.store
    }

    /// The CHASM engine.
    pub fn engine(&self) -> &Arc<ChasmEngine> {
        &self.engine
    }

    fn key_of(&self, run_key: RunKey) -> Result<ExecutionKey> {
        self.runs
            .read()
            .expect("run index poisoned")
            .get(&run_key)
            .cloned()
            .ok_or_else(|| anyhow!("run {:?} is not a fast-path run", run_key.0))
    }

    /// Run one transition. A kernel refusal or a refused token commits nothing and
    /// comes back as the existing runtime's typed error.
    async fn transition<R: Send>(
        &self,
        key: &ExecutionKey,
        mut f: impl FnMut(&mut WorkflowRun, &mut dyn MutableContext) -> Result<R, WorkflowError> + Send,
        mut check: impl FnMut(&WorkflowRun) -> Result<(), &'static str> + Send,
    ) -> Result<R> {
        let mut refusal = None;
        let outcome = self
            .typed
            .update(&reference(key), |c, ctx| {
                refusal = None;
                if let Err(reason) = check(c) {
                    refusal = Some(Refusal::NotFound(reason));
                    return Err(ChasmError::FailedPrecondition(reason.into()));
                }
                match f(c, ctx) {
                    Ok(value) => Ok(value),
                    Err(WorkflowError::Rejected(reject)) => {
                        refusal = Some(Refusal::Kernel(reject));
                        Err(ChasmError::FailedPrecondition("kernel rejected".into()))
                    }
                    Err(WorkflowError::Chasm(error)) => Err(error),
                }
            })
            .await;
        match (outcome, refusal) {
            (Ok((value, _)), _) => Ok(value),
            (Err(_), Some(Refusal::Kernel(reject))) => Err(KernelRejected(reject).into()),
            (Err(_), Some(Refusal::NotFound(reason))) => {
                Err(ActivityTaskNotFound { reason }.into())
            }
            (Err(error), None) => Err(anyhow!("fast-path transition on {key:?}: {error:?}")),
        }
    }

    /// Apply one kernel command and return the committed state, waking history
    /// long-polls when it appended events.
    async fn apply(&self, key: &ExecutionKey, command: Command) -> Result<WorkflowState> {
        let state = self
            .transition(
                key,
                |c, ctx| c.apply(command.clone(), ctx).map(|t| t.next_state),
                |_| Ok(()),
            )
            .await?;
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    async fn read<R: Send>(
        &self,
        key: &ExecutionKey,
        f: impl FnOnce(&WorkflowRun) -> Result<R, ChasmError> + Send,
    ) -> Result<R> {
        self.typed
            .read(&reference(key), |c, _| f(c))
            .await
            .map_err(|e| anyhow!("read {key:?}: {e:?}"))
    }

    /// Start a workflow, resolving a collision with the id's current run as the
    /// existing runtime does (`runtime/lifecycle.rs`, `resolve_conflict`, after
    /// v1.31.0's `startworkflow/api.go` handleConflict). Terminate-existing is out
    /// of the spike's scope and refused.
    pub async fn start(&self, mut req: StartRequest) -> Result<StartWorkflowResult> {
        req.eager_execution_accepted = false;
        req.reserved_poller_identity = None;
        let key = execution_key(req.namespace_id, &req.workflow_id, req.run_id);
        let request_id = req.request.request_id.0.clone();

        if let Some(current) = self
            .typed
            .reference(&key.namespace_id, &key.business_id)
            .await?
        {
            let state = self
                .read(&current.execution_key, |c| c.state())
                .await?
                .ok_or_else(|| anyhow!("current run of {:?} has no state", key.business_id))?;
            if let Some(result) =
                resolve_conflict(&state, &request_id, req.conflict_policy, req.reuse_policy)?
            {
                return Ok(result);
            }
        }

        // Index the run before its start commits. The engine dispatches the first
        // workflow task as soon as the commit is durable, so a worker can poll and
        // complete it before `start_with` returns here; completion looks the run up
        // in this index. Every outcome that did not create this run removes it.
        let run_key = req.run_key;
        self.runs
            .write()
            .expect("run index poisoned")
            .insert(run_key, key.clone());
        let result = self.start_new(req, key, request_id).await;
        let keep = match &result {
            Ok(StartWorkflowResult::Started { .. }) => true,
            Ok(StartWorkflowResult::Deduped { run_key: kept, .. }) => *kept == run_key,
            _ => false,
        };
        if !keep {
            self.runs
                .write()
                .expect("run index poisoned")
                .remove(&run_key);
        }
        result
    }

    /// The commit half of [`Self::start`], once no current run decides the outcome.
    async fn start_new(
        &self,
        req: StartRequest,
        key: ExecutionKey,
        request_id: String,
    ) -> Result<StartWorkflowResult> {
        let mut refusal = None;
        let outcome = self
            .typed
            .start_with(
                key.clone(),
                WorkflowRun::initial(&req.run_key)?,
                Some(request_id),
                BusinessIdPolicy::default(),
                |c, ctx| match c.start(req.clone(), ctx) {
                    Ok(_) => Ok(()),
                    Err(WorkflowError::Rejected(reject)) => {
                        refusal = Some(reject);
                        Err(ChasmError::FailedPrecondition("kernel rejected".into()))
                    }
                    Err(WorkflowError::Chasm(error)) => Err(error),
                },
            )
            .await;
        let outcome = match (outcome, refusal) {
            (Ok(outcome), _) => outcome,
            (Err(_), Some(reject)) => return Err(KernelRejected(reject).into()),
            // Another start won the id between the read above and this commit.
            (Err(ChasmError::BusinessIdConflict(_)), None) => {
                let current = self
                    .typed
                    .reference(&key.namespace_id, &key.business_id)
                    .await?
                    .ok_or_else(|| anyhow!("a start conflicted with a run that is gone"))?;
                let state = self
                    .read(&current.execution_key, |c| c.state())
                    .await?
                    .ok_or_else(|| anyhow!("conflicting run has no state"))?;
                return Ok(StartWorkflowResult::Rejected {
                    run_key: state.run_key,
                    run_id: state.run_id,
                    reason: StartRejectReason::ConflictPolicyFail,
                });
            }
            (Err(error), None) => return Err(anyhow!("fast-path start: {error:?}")),
        };
        let state = self
            .read(&outcome.reference.execution_key, |c| c.state())
            .await?
            .ok_or_else(|| anyhow!("started run has no state"))?;
        if !outcome.created {
            // The same request id started this run before (CHASM's request-id
            // idempotency on the current-run pointer).
            return Ok(StartWorkflowResult::Deduped {
                run_key: state.run_key,
                run_id: state.run_id,
                execution_status: state.status,
                eager_workflow_task: None,
            });
        }
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(StartWorkflowResult::Started {
            run_key: state.run_key,
            run_id: state.run_id,
            mutation_metadata: MutationMetadata {
                transition_seq: state.transition_seq,
                last_event_id: state.last_event_id,
                execution_status: state.status,
            },
            eager_workflow_task: None,
        })
    }

    /// Signal a run.
    pub async fn signal(&self, run_key: RunKey, req: SignalRequest) -> Result<WorkflowState> {
        let key = self.key_of(run_key)?;
        self.apply(&key, Command::Signal(req)).await
    }

    /// Wait up to `timeout` for a workflow task on `queue` and start it.
    ///
    /// Only the wait belongs to the caller. Once `pop` hands over an entry, this
    /// call holds the only copy of it, so the start runs on its own task: a poll
    /// whose client cancels it mid-start would otherwise drop the entry, and
    /// nothing queues it again while the process lives. If the start commits and
    /// nobody is left to receive it, the task's start-to-close timeout brings it
    /// back, as it does for a poll response lost on the wire.
    pub async fn poll_workflow_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        timeout: Duration,
    ) -> Result<Option<StartedWorkflowTask>> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = (
            queue.namespace_id,
            queue.task_queue.0.clone(),
            TaskKind::Workflow,
        );
        loop {
            let Some(entry) = self.matching.pop(&id, deadline).await else {
                return Ok(None);
            };
            let (fast, id, queue, identity) = (
                Arc::clone(self),
                id.clone(),
                queue.clone(),
                identity.clone(),
            );
            let started = tokio::spawn(async move {
                let _starting = Waiting::new(&fast.starting);
                fast.start_polled_workflow_task(id, entry, &queue, identity)
                    .await
            })
            .await
            .map_err(|error| anyhow!("a workflow-task start did not finish: {error}"))??;
            if let Some(task) = started {
                return Ok(Some(task));
            }
        }
    }

    /// Start the workflow task `entry` names: the started task, `None` when the
    /// entry is stale, or the error after putting the entry back.
    async fn start_polled_workflow_task(
        &self,
        id: QueueId,
        entry: Entry,
        queue: &QueueKey,
        identity: WorkerIdentity,
    ) -> Result<Option<StartedWorkflowTask>> {
        let Entry::Workflow { key, logical_seq } = &entry else {
            return Ok(None);
        };
        let request = StartWorkflowTaskRequest {
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: LogicalTaskSeq(*logical_seq),
            worker_identity: identity.clone(),
            request_id: Uuid::new_v4().to_string(),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: false,
            target_deployment_version: None,
            polled_task_queue: queue.task_queue.clone(),
            now: OffsetDateTime::now_utc(),
        };
        let started = self
            .transition(
                key,
                |c, ctx| {
                    let mut request = request.clone();
                    // The encoded history the run holds stands in for the
                    // persisted history size the existing path measures.
                    request.history_size_bytes =
                        i64::try_from(c.history_bytes()?).unwrap_or(i64::MAX);
                    c.apply(Command::WorkflowTaskStarted(request), ctx)
                        .map(|t| t.next_state)
                },
                |_| Ok(()),
            )
            .await;
        match started {
            Ok(state) => started_workflow_task(&state, identity, queue).map(Some),
            // Stale: the task started already or was superseded.
            Err(error) if error.is::<KernelRejected>() => Ok(None),
            Err(error) => {
                self.matching.unpop(&id, entry);
                Err(error)
            }
        }
    }

    /// Complete a started workflow task.
    pub async fn complete_workflow_task(
        &self,
        mut req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowState> {
        let key = self.key_of(req.token.run_key)?;
        req.sticky = None;
        req.eager_activities = Default::default();
        req.inline_workflow_task = None;
        self.apply(&key, Command::WorkflowTaskCompleted(req)).await
    }

    /// Fail a started workflow task. A message-too-large failure force-terminates
    /// the run in v1.31.0 and is out of the spike's scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn fail_workflow_task(
        &self,
        token: WorkflowTaskToken,
        failure_cause: WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        worker_identity: WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
    ) -> Result<()> {
        if matches!(failure_cause, WorkflowTaskFailedCause::GrpcMessageTooLarge) {
            bail!("the fast path does not terminate runs on a message-too-large failure");
        }
        let key = self.key_of(token.run_key)?;
        let state = self
            .transition(
                &key,
                |c, ctx| {
                    let history_size_bytes = i64::try_from(c.history_bytes()?).unwrap_or(i64::MAX);
                    c.apply(
                        Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                            logical_seq: token.logical_seq,
                            started_event_id: token.started_event_id,
                            failure_cause: failure_cause.clone(),
                            failure_details: failure_details.clone(),
                            worker_identity: worker_identity.clone(),
                            request: request.clone(),
                            now,
                            reset_reapply: Vec::new(),
                            history_size_bytes,
                            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                            terminate_reason: None,
                        }),
                        ctx,
                    )
                    .map(|t| t.next_state)
                },
                |_| Ok(()),
            )
            .await?;
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(())
    }

    /// Wait up to `timeout` for an activity task on `queue` and start it. As for
    /// a workflow task, only the wait belongs to the caller; see
    /// [`FastPath::poll_workflow_task`].
    pub async fn poll_activity_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        timeout: Duration,
    ) -> Result<Option<StartedActivityTask>> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = (
            queue.namespace_id,
            queue.task_queue.0.clone(),
            TaskKind::Activity,
        );
        loop {
            let Some(entry) = self.matching.pop(&id, deadline).await else {
                return Ok(None);
            };
            let (fast, id, queue, identity) = (
                Arc::clone(self),
                id.clone(),
                queue.clone(),
                identity.clone(),
            );
            let started = tokio::spawn(async move {
                let _starting = Waiting::new(&fast.starting);
                fast.start_polled_activity_task(id, entry, &queue, identity)
                    .await
            })
            .await
            .map_err(|error| anyhow!("an activity-task start did not finish: {error}"))??;
            if let Some(task) = started {
                return Ok(Some(task));
            }
        }
    }

    /// Start the activity attempt `entry` names: the started task, `None` when
    /// the entry is stale, or the error after putting the entry back.
    async fn start_polled_activity_task(
        &self,
        id: QueueId,
        entry: Entry,
        queue: &QueueKey,
        identity: WorkerIdentity,
    ) -> Result<Option<StartedActivityTask>> {
        let Entry::Activity {
            key,
            activity_id,
            attempt,
            stamp,
        } = &entry
        else {
            return Ok(None);
        };
        let started = self
            .transition(
                key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    let transition = c.start_activity(
                        ActivityStartRequest {
                            request_id: Some(Uuid::new_v4()),
                            activity_id: activity_id.clone(),
                            identity: identity.clone(),
                            principal: None,
                            mode: ActivityStartMode::Poll,
                            now,
                        },
                        ctx,
                    )?;
                    let schedule = scheduled_event(c, &transition.next_state, activity_id)?;
                    Ok((transition.next_state, schedule))
                },
                |c| {
                    // A dispatch is for one attempt; once that attempt started
                    // or moved on, the entry is stale.
                    let waiting = c.state().ok().flatten().is_some_and(|s| {
                        s.activities.get(activity_id).is_some_and(|a| {
                            a.attempt == *attempt
                                && a.stamp == *stamp
                                && a.started_event_id.is_none()
                                && a.started_at.is_none()
                        })
                    });
                    if waiting {
                        Ok(())
                    } else {
                        Err("stale activity dispatch")
                    }
                },
            )
            .await;
        match started {
            Ok((state, schedule)) => {
                started_activity_task(&state, activity_id, &schedule, queue).map(Some)
            }
            Err(error) if error.is::<KernelRejected>() || error.is::<ActivityTaskNotFound>() => {
                Ok(None)
            }
            Err(error) => {
                self.matching.unpop(&id, entry);
                Err(error)
            }
        }
    }

    /// Complete the started attempt `token` names.
    pub async fn complete_activity(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(token.run_key)?;
        let state = self
            .transition(
                &key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    c.apply(
                        Command::ActivityResolved(ActivityResolvedRequest {
                            activity_id: token.activity_id.clone(),
                            resolution: ActivityResolution::Completed {
                                result: result.clone(),
                            },
                            worker_identity: identity.clone(),
                            request: request.clone(),
                            now,
                        }),
                        ctx,
                    )
                    .map(|t| t.next_state)
                },
                |c| check_token(c, &token),
            )
            .await?;
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    /// Fail the started attempt `token` names: retry it if its policy allows,
    /// else fail the activity.
    pub async fn fail_activity(
        &self,
        token: ActivityTaskToken,
        failure: Payload,
        classification: ActivityFailure,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<FailOutcome> {
        let key = self.key_of(token.run_key)?;
        let outcome = self
            .transition(
                &key,
                |c, ctx| {
                    c.fail_activity(
                        &token.activity_id,
                        failure.clone(),
                        &classification,
                        identity.clone(),
                        request.clone(),
                        ctx,
                    )
                },
                |c| check_token(c, &token),
            )
            .await?;
        if let FailOutcome::Failed(_) = outcome {
            let state = self.load_run(token.run_key).await?;
            if let Some(state) = state {
                self.waits.notify(state.run_key, state.last_event_id).await;
            }
        }
        Ok(outcome)
    }

    /// A fast-path run's state; `None` when `run_key` is not one.
    pub async fn load_run(&self, run_key: RunKey) -> Result<Option<WorkflowState>> {
        let Ok(key) = self.key_of(run_key) else {
            return Ok(None);
        };
        self.read(&key, |c| c.state()).await
    }

    /// The events after `after_event_id`, at most `limit`, with principals.
    pub async fn history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<(HistoryEvent, Option<EventPrincipal>)>> {
        let key = self.key_of(run_key)?;
        let history = self.read(&key, |c| c.history()).await?;
        Ok(history
            .into_iter()
            .filter(|(event, _)| event.event_id > after_event_id)
            .take(limit)
            .collect())
    }

    /// The run a workflow id resolves to: `run_id`'s run, or the current one.
    pub async fn resolve(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunKey>> {
        if let Some(run_id) = run_id {
            let run_key = RunKey::derive(namespace_id, workflow_id, run_id);
            return Ok(self.owns_run(run_key).then_some(run_key));
        }
        let Some(current) = self
            .typed
            .reference(&namespace_id.0.to_string(), &workflow_id.0)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(
            self.read(&current.execution_key, |c| c.run_key()).await?,
        ))
    }

    /// How many runs the fast path holds, open and closed: nothing is evicted.
    pub fn run_count(&self) -> usize {
        self.runs.read().expect("run index poisoned").len()
    }

    /// Open runs by what each waits on (with the oldest wait and a few workflow
    /// ids), and the depth of every matching queue. A diagnostic for runs that
    /// stop making progress: it reads memory only, never the log.
    pub async fn stall_report(&self) -> String {
        let keys: Vec<ExecutionKey> = self
            .runs
            .read()
            .expect("run index poisoned")
            .values()
            .cloned()
            .collect();
        let now = OffsetDateTime::now_utc();
        // class -> (count, oldest wait in seconds, example workflow ids)
        let mut classes: BTreeMap<&'static str, (usize, f64, Vec<String>)> = BTreeMap::new();
        for key in keys {
            let state = self
                .read(&key, |c| Ok(c.state().ok().flatten()))
                .await
                .ok()
                .flatten();
            let (class, since) = match &state {
                None => ("unreadable", None),
                Some(s) if !s.status.is_open() => ("closed", None),
                Some(s) => match &s.pending_workflow_task {
                    Some(t) if t.started_at.is_none() => ("wft scheduled", Some(t.scheduled_at)),
                    Some(t) => ("wft started", t.started_at),
                    None if let Some(a) =
                        s.activities.values().find(|a| a.started_at.is_none()) =>
                    {
                        ("activity scheduled", Some(a.scheduled_at))
                    }
                    None if !s.activities.is_empty() => ("activity started", None),
                    None => ("open, nothing pending", None),
                },
            };
            let entry = classes.entry(class).or_insert((0, 0.0, Vec::new()));
            entry.0 += 1;
            if let Some(since) = since {
                entry.1 = entry.1.max((now - since).as_seconds_f64());
            }
            if class != "closed" && entry.2.len() < 3 {
                entry.2.push(key.business_id.clone());
            }
        }
        let queues: Vec<String> = self
            .matching
            .queues
            .lock()
            .expect("matching lock poisoned")
            .iter()
            .map(|((_, task_queue, kind), queue)| {
                let depth = queue.entries.lock().expect("queue lock poisoned").len();
                let waiting = queue.waiting.load(Ordering::Relaxed);
                format!("{task_queue}/{kind:?}={depth} ({waiting} waiting)")
            })
            .collect();
        let runs: Vec<String> = classes
            .iter()
            .map(|(class, (n, oldest, ids))| {
                format!("{class}={n} (oldest {oldest:.0}s, e.g. {ids:?})")
            })
            .collect();
        format!(
            "runs: {}; queues: {}; starts in flight: {}",
            runs.join(", "),
            queues.join(", "),
            self.starting.load(Ordering::Relaxed)
        )
    }

    /// Every fast-path run in `namespace_id`.
    pub fn runs_in(&self, namespace_id: NamespaceId) -> Vec<RunKey> {
        let wanted = namespace_id.0.to_string();
        self.runs
            .read()
            .expect("run index poisoned")
            .iter()
            .filter(|(_, key)| key.namespace_id == wanted)
            .map(|(run_key, _)| *run_key)
            .collect()
    }
}

/// The existing runtime's conflict and reuse matrix against the id's current run
/// (`runtime/lifecycle.rs`, `resolve_conflict`). `None` means start a new run.
fn resolve_conflict(
    state: &WorkflowState,
    request_id: &str,
    conflict_policy: WorkflowIdConflictPolicy,
    reuse_policy: WorkflowIdReusePolicy,
) -> Result<Option<StartWorkflowResult>> {
    // A retried start whose request id authored this run's start event is deduped
    // before any policy applies, open or closed (startworkflow/api.go handleConflict
    // @ v1.31.0).
    if state.request_id_infos.get(request_id).is_some_and(|info| {
        info.event_type == tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    }) {
        return Ok(Some(StartWorkflowResult::Deduped {
            run_key: state.run_key,
            run_id: state.run_id,
            execution_status: state.status,
            eager_workflow_task: None,
        }));
    }
    let rejected = |reason| {
        Ok(Some(StartWorkflowResult::Rejected {
            run_key: state.run_key,
            run_id: state.run_id,
            reason,
        }))
    };
    if state.status.is_open() {
        return match conflict_policy {
            WorkflowIdConflictPolicy::Fail => rejected(StartRejectReason::ConflictPolicyFail),
            WorkflowIdConflictPolicy::UseExisting => Ok(Some(StartWorkflowResult::UsedExisting {
                run_key: state.run_key,
                run_id: state.run_id,
            })),
            WorkflowIdConflictPolicy::TerminateExisting => {
                bail!("the fast path does not terminate an existing run to start a new one")
            }
        };
    }
    match reuse_policy {
        WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::TerminateIfRunning => {
            Ok(None)
        }
        WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
            if matches!(
                state.status,
                ExecutionStatus::Failed
                    | ExecutionStatus::Cancelled
                    | ExecutionStatus::Terminated
                    | ExecutionStatus::TimedOut
            ) {
                Ok(None)
            } else {
                rejected(StartRejectReason::ReuseAllowFailedOnly)
            }
        }
        WorkflowIdReusePolicy::RejectDuplicate => rejected(StartRejectReason::ReuseRejectDuplicate),
    }
}

/// The existing runtime's activity-token fence, minus the shard epoch (see
/// [`EPOCH`]): the token's attempt must still be the live, started attempt.
fn check_token(c: &WorkflowRun, token: &ActivityTaskToken) -> Result<(), &'static str> {
    let Some(state) = c.state().ok().flatten() else {
        return Err("run not found");
    };
    let Some(activity) = state.activities.get(&token.activity_id) else {
        return Err("activity not found");
    };
    if activity.schedule_event_id != token.schedule_event_id {
        return Err("schedule event id mismatch");
    }
    if activity.attempt != token.attempt {
        return Err("attempt mismatch");
    }
    if activity.started_at.is_none() {
        return Err("activity not started");
    }
    Ok(())
}

/// What an activity's scheduled event carries that its state does not.
#[derive(Debug, Clone)]
struct Schedule {
    input: Payloads,
    header: Option<tokeira_types::Headers>,
}

/// The activity's scheduled event, read from the run's own history: v1.31.0
/// takes input and header from it (`mutable_state_impl.go` GetActivityScheduledEvent).
fn scheduled_event(
    c: &WorkflowRun,
    state: &WorkflowState,
    activity_id: &str,
) -> Result<Schedule, WorkflowError> {
    let schedule_event_id = state
        .activities
        .get(activity_id)
        .map(|a| a.schedule_event_id)
        .ok_or_else(|| ChasmError::Internal(format!("no activity {activity_id}")))?;
    let history = c.history()?;
    history
        .into_iter()
        .find_map(|(event, _)| match event {
            HistoryEvent {
                event_id,
                kind:
                    HistoryEventKind::ActivityTaskScheduled {
                        activity_id: scheduled,
                        input,
                        header,
                        ..
                    },
                ..
            } if event_id == schedule_event_id && scheduled == activity_id => {
                Some(Schedule { input, header })
            }
            _ => None,
        })
        .ok_or_else(|| {
            WorkflowError::Chasm(ChasmError::Internal(format!(
                "no scheduled event {schedule_event_id} for activity {activity_id}"
            )))
        })
}

/// The runtime's `started_workflow_task` (`runtime/workflow_task.rs`), never a
/// sticky match: the fast path strips sticky affinity.
fn started_workflow_task(
    state: &WorkflowState,
    worker_identity: WorkerIdentity,
    queue: &QueueKey,
) -> Result<StartedWorkflowTask> {
    let pending = state
        .pending_workflow_task
        .clone()
        .ok_or_else(|| anyhow!("no workflow task after its start"))?;
    let started_event_id = pending
        .started_event_id
        .ok_or_else(|| anyhow!("started workflow task has no started event"))?;
    let started_at = pending
        .started_at
        .ok_or_else(|| anyhow!("started workflow task has no start time"))?;
    Ok(StartedWorkflowTask {
        scheduled_task_queue: state.current_workflow_task_queue().clone(),
        advice: pending.advice.clone(),
        run_key: state.run_key,
        run_id: state.run_id,
        workflow_id: state.workflow_id.clone(),
        task_queue: state.task_queue.clone(),
        previous_started_event_id: state.previous_started_event_id,
        last_event_id_at_start: state.last_event_id,
        is_sticky_match: false,
        scheduled_time: pending.scheduled_at,
        started_time: started_at,
        workflow_task_timeout: state.workflow_task_timeout,
        worker_identity,
        target_worker_deployment_version_changed: pending.target_worker_deployment_version_changed,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id,
            attempt: pending.attempt,
            shard_epoch: EPOCH,
        },
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            state.task_queue.clone(),
            WorkerTaskClass::Workflow,
        ),
    })
}

/// The runtime's `activity_start_response` (`runtime/activity.rs`) for a fresh
/// start (never a replayed duplicate).
fn started_activity_task(
    state: &WorkflowState,
    activity_id: &str,
    schedule: &Schedule,
    queue: &QueueKey,
) -> Result<StartedActivityTask> {
    let activity = state
        .activities
        .get(activity_id)
        .ok_or_else(|| anyhow!("no activity {activity_id} after its start"))?;
    Ok(StartedActivityTask {
        replayed: false,
        priority: merge_priority(state.priority.as_ref(), activity.priority.as_ref()),
        run_key: state.run_key,
        run_id: state.run_id,
        activity_id: activity.activity_id.clone(),
        activity_type: activity.activity_type.clone(),
        task_queue: queue.task_queue.clone(),
        token: ActivityTaskToken {
            run_key: state.run_key,
            activity_id: activity.activity_id.clone(),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            shard_epoch: EPOCH,
        },
        input: schedule.input.clone(),
        attempt: activity.attempt,
        workflow_id: state.workflow_id.0.clone(),
        workflow_type: state.workflow_type.0.clone(),
        header: schedule.header.clone(),
        retry_policy: activity.retry_policy.clone(),
        heartbeat_details: activity.heartbeat_details.clone(),
        scheduled_time: activity.scheduled_at,
        current_attempt_scheduled_time: activity.current_attempt_scheduled_at,
        started_time: activity
            .started_at
            .ok_or_else(|| anyhow!("started activity has no start time"))?,
        schedule_to_close_timeout: activity.schedule_to_close_timeout,
        start_to_close_timeout: activity.start_to_close_timeout,
        heartbeat_timeout: activity.heartbeat_timeout,
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            queue.task_queue.clone(),
            WorkerTaskClass::Activity,
        ),
    })
}
