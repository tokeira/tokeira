//! What clients and workers can do with the workflows of the fast path.
//!
//! A workflow's run is a component of a CHASM engine whose store is the logs ([`LogNodes`]).
//! What a command does to a run is decided by the kernel ([`WorkflowRun`]). This module takes the
//! calls: it finds the run, lets the kernel decide, makes the change durable, and tells whoever
//! waits for it.
//!
//! **Each change has its workflow ID to itself.** A call takes the ID's lock first. Then it reads
//! the run, decides, and hands the lock over with the change (`FastPath::change`). So what a call
//! has read still holds when it decides, and v1.32.0's checks can be made in its order, which it
//! makes under a lock as well.
//!
//! **A run that has finished can be in the store alone.** Then the first call for it brings it back
//! into memory. Each call keeps its run there until it is through (`FastPath::in_memory`), so what
//! it looks at doesn't go between two looks. A run that goes on, or that owes something, is always
//! in memory, and what works for such a run only looks there (`FastPath::loaded`).
//!
//! **A change that has gone to the log is carried through.** Once it is durable, its tasks have
//! to get to the workers, its timers have to run, and its waiters have to be told, whether or not
//! the caller is still there. So the commit and all of that is a task of its own.
//!
//! **What only memory has can go.** The queues of the workers, the requests of updates that no
//! worker has answered, and buffered queries are as in v1.32.0 lost with the process. The run
//! itself owes its tasks and timers until they are done, so a start hands them out again
//! (`opening`).
//!
//! What clients ask for is in `clients`, `updates` and `queries`. Workers are asked for in
//! `polls`, and their answers are in `completion` and `activities`. How a workflow goes on in
//! another run is in `chains`.
//!
//! What a run asks for and somebody else has to do is a debt of the run (`debts`). It is about
//! other workflows (`cross_run`) and children (`children`), about calls over Nexus (`nexus`), and
//! about those who hear of its end (`callbacks`).

use std::{
    fmt,
    sync::{Arc, Weak},
};

use anyhow::{Context as _, Result, anyhow, bail};
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, ChasmNode, EngineComponent as _, ExecutionKey, MutableContext,
    Registry, VersionedTransition,
};
use tokeira_edge::HistoryWaitRegistry;
use tokeira_kernel::{
    Command, DispatchOp, HistoryEvent, Reject, StartRequest, Transition, WorkflowState,
    WorkflowTaskType,
};
use tokeira_runtime::{
    BufferedQueryRegistry, KernelRejected, NexusNamespaceResolver, QueryAnswers,
    chasm::{
        ChasmEngine, CommitOutcome, DispatchMultiplexer, Engine as _, NewExecution,
        NoopVisibilitySink, TransitionContext, TypedEngine, UpdateRequest,
    },
    record_speculative_workflow_task_outcome,
};
use tokeira_storage::fast_path::IdHash;
use tokeira_types::{EventPrincipal, NamespaceId, RunId, RunKey, ShardEpoch, WorkflowId};
use tokio::time::timeout;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::Instrument as _;

use crate::{
    matching::Matching,
    nodes::{CALLER, LogNodes, committing, place},
    record::{ROOT, log_for},
    residents::{Hold, IdGuard, Pinned, Resident, Table, id_hash},
    serving::{Logs, LookupError, StopReason},
    updates::UpdateRegistry,
    workflow::{FastPathLibrary, WorkflowData, WorkflowError, WorkflowRun, at, workflow_archetype},
    writer::{PATIENCE, WriteError},
};

mod activities;
mod callbacks;
mod chains;
mod children;
mod clients;
mod completion;
mod cross_run;
mod debts;
mod nexus;
mod opening;
mod polls;
mod queries;
mod retention;
#[cfg(test)]
mod tests;
mod timers;
mod updates;

pub use activities::Attempt;
pub use completion::CompletedWorkflowTask;
use cross_run::found_in_time;
pub use nexus::NexusDeps;
use polls::needs;
pub use retention::NamespaceRetention;
pub use updates::UpdateCall;

/// The epoch that each token has. One server has all logs, and a log that another one takes over
/// stops this one, so there is no shard that could change hands.
const EPOCH: ShardEpoch = ShardEpoch::ZERO;

/// The run `run` if it is a workflow's. The deliveries of its callbacks lie in the same table, and
/// a client that asks for them by their key doesn't find them.
fn workflow(table: &Table, run: RunKey) -> Option<&Resident> {
    table.get(run).filter(|resident| is_workflow(resident))
}

/// Whether `resident` is a workflow's run, as far as memory knows.
fn is_workflow(resident: &Resident) -> bool {
    resident
        .archetype()
        .is_none_or(|kind| kind == workflow_archetype())
}

/// Something that v1.32.0 does and the fast path doesn't. Nothing was changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{feature} isn't available on Tokeira's fast path")]
pub struct NotOnFastPath {
    /// What was asked for, as the subject of a sentence.
    pub feature: &'static str,
}

/// What the fast path needs from the server around it.
#[derive(Clone)]
pub struct FastPathConfig {
    /// Queries that wait until a workflow task is done. The edge has the same registry: it gives
    /// a started task those that can ride along.
    pub buffered_queries: BufferedQueryRegistry,
    /// The names of namespaces, for metrics and for what a workflow records about others. It also
    /// says that a namespace is gone. Without it nothing is counted that has a name, events leave
    /// the names out, and every namespace is there.
    pub namespace_names: Option<Arc<dyn NexusNamespaceResolver>>,
    /// How long each namespace keeps its workflows once they have closed. Without it that is as if
    /// nobody knew the namespaces, which is a day.
    pub retention: Option<Arc<dyn NamespaceRetention>>,
    /// Whether an activity that asks for it may start together with the completion that schedules
    /// it (`system.enableActivityEagerExecution`, on by default,
    /// `common/dynamicconfig/constants.go:203-207 @ v1.32.0`).
    pub eager_activities: bool,
    /// What Nexus calls go through.
    pub nexus: NexusDeps,
    /// The time in Unix nanoseconds. Only tests set it.
    pub(crate) clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
}

impl Default for FastPathConfig {
    fn default() -> Self {
        Self {
            buffered_queries: BufferedQueryRegistry::default(),
            namespace_names: None,
            retention: None,
            eager_activities: true,
            nexus: NexusDeps::default(),
            clock: None,
        }
    }
}

impl fmt::Debug for FastPathConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FastPathConfig")
            .field("namespace_names", &self.namespace_names.is_some())
            .field("retention", &self.retention.is_some())
            .field("eager_activities", &self.eager_activities)
            .field("nexus", &self.nexus)
            .finish_non_exhaustive()
    }
}

/// The workflows of the fast path. See the module's documentation.
pub struct FastPath {
    logs: Arc<Logs>,
    engine: Arc<ChasmEngine>,
    /// Where the engine's work outside a run goes.
    dispatch: Arc<DispatchMultiplexer>,
    matching: Arc<Matching>,
    waits: HistoryWaitRegistry,
    queries: BufferedQueryRegistry,
    updates: Arc<UpdateRegistry>,
    names: Option<Arc<dyn NexusNamespaceResolver>>,
    retention: Option<Arc<dyn NamespaceRetention>>,
    eager_activities: bool,
    nexus: NexusDeps,
    debtors: debts::Debtors,
    turns: timers::Turns,
    jobs: timers::Jobs,
    _stops_timers: DropGuard,
}

impl fmt::Debug for FastPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FastPath")
            .field("logs", &self.logs)
            .finish_non_exhaustive()
    }
}

/// What a change comes to, once the call has seen the run.
enum Step<C, A> {
    /// Write the run as it is now, and go on with this once that is durable.
    Commit(C),
    /// Write nothing. This is the answer.
    Keep(A),
}

/// A run as memory has it, and the version that a change of it is made from.
struct Loaded {
    run: WorkflowRun,
    version: VersionedTransition,
}

/// A change that is decided and has all the locks that it needs.
struct Decided<C> {
    guard: IdGuard,
    /// The run as the change leaves it. If that closes the run, its data is in `closed`.
    request: UpdateRequest,
    /// The data of a run that the change closes, and when it does so. When it may be deleted has
    /// still to be put in.
    closed: Option<(WorkflowData, OffsetDateTime)>,
    /// If the change closes the run and another one follows, that is this one, and it begins with
    /// the change.
    next: Option<NewExecution>,
    /// If the change makes a speculative workflow task a normal one, the run with that. Not every
    /// caller finds that out, but those who read the history want to know.
    kept: Option<Box<WorkflowState>>,
    /// What the caller goes on with ([`Step::Commit`]).
    done: C,
}

/// What [`FastPath::round`] gives. An answer can be a whole state. It is in a box, so that the
/// futures that wait for one don't need a large stack.
type Round<C, A> = Option<Box<Step<Decided<C>, A>>>;

impl FastPath {
    /// The workflows of `logs`. `waits` are the edge's calls that wait for more history.
    ///
    /// Everything here waits for the logs. Once they serve ([`Logs::open`]), calls are taken, and
    /// the workflows that a start has found get their deadlines and tasks back.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime.
    ///
    /// # Errors
    ///
    /// If the engine doesn't take the fast path's components. That is a defect of the build.
    pub fn new(
        logs: Arc<Logs>,
        config: FastPathConfig,
        waits: HistoryWaitRegistry,
    ) -> Result<Arc<Self>> {
        let mut registry = Registry::builder();
        registry.register_library::<FastPathLibrary>()?;
        let matching = Arc::new(Matching::default());
        let dispatch = Arc::new(DispatchMultiplexer::default());
        let names = config.namespace_names;
        dispatch.register(Arc::new(timers::WorkflowTasks {
            matching: matching.clone(),
            names: names.clone(),
        }))?;
        dispatch.register(Arc::new(timers::ActivityTasks {
            matching: matching.clone(),
        }))?;
        let mut engine = ChasmEngine::new(
            Arc::new(LogNodes::new(logs.clone())),
            Arc::new(registry.build()),
            dispatch.clone(),
            // The records that lists and counts read are made from the workflow's state, by a
            // writer of their own.
            Arc::new(NoopVisibilitySink),
        );
        if let Some(clock) = config.clock {
            engine = engine.with_clock(clock);
        }
        let stop_timers = CancellationToken::new();
        let fast = Arc::new(Self {
            logs: logs.clone(),
            engine: Arc::new(engine),
            dispatch,
            matching,
            waits,
            queries: config.buffered_queries,
            updates: Arc::default(),
            names,
            retention: config.retention,
            eager_activities: config.eager_activities,
            nexus: config.nexus,
            debtors: debts::Debtors::default(),
            turns: timers::Turns::default(),
            jobs: timers::Jobs::default(),
            _stops_timers: stop_timers.clone().drop_guard(),
        });
        fast.dispatch
            .register(Arc::new(debts::Debts(Arc::downgrade(&fast))))?;
        timers::run(&fast, stop_timers);
        tokio::spawn(opening::resume(Arc::downgrade(&fast), logs));
        Ok(fast)
    }

    /// The logs, for the server that starts and stops them.
    #[must_use]
    pub fn logs(&self) -> &Arc<Logs> {
        &self.logs
    }

    /// Wait until the logs serve, or refuse the call.
    async fn ready(&self) -> Result<()> {
        self.logs.ready().await.map_err(refusal)
    }

    fn now(&self) -> OffsetDateTime {
        at(self.engine.now())
    }

    async fn lock(&self, key: &ExecutionKey) -> Result<IdGuard> {
        let (log, _) = place(key)?;
        let id = id_of(key);
        self.logs.lock(log, &[id]).await.map_err(refusal)
    }

    /// [`Self::lock`] for a change that closes the run. The calls to other runs that are under way
    /// come to their end before that ([`Self::change`]).
    async fn lock_to_close(&self, key: &ExecutionKey) -> Result<(IdGuard, Hold)> {
        let closing = self.closing(key).await?;
        Ok((self.lock(key).await?, closing))
    }

    async fn closing(&self, key: &ExecutionKey) -> Result<Hold> {
        let (log, _) = place(key)?;
        self.logs.closing(log, id_of(key)).await.map_err(refusal)
    }

    /// Have the run `key` in memory for as long as the answer lives.
    async fn in_memory(&self, key: &ExecutionKey) -> Result<Pinned> {
        let (log, run) = place(key)?;
        let found = self.logs.find(Some(log), run).await;
        let found = found.map_err(|error| unfound(error, Some(&key.business_id)))?;
        let (_, pinned) = found.ok_or(KernelRejected(Reject::MissingRun))?;
        Ok(pinned)
    }

    /// The run `key` as memory has it. The caller knows that it is there if it exists
    /// ([`Self::in_memory`]).
    fn loaded(&self, key: &ExecutionKey) -> Result<Loaded> {
        let (log, run) = place(key)?;
        let table = self.logs.residents().table(log);
        load(
            run,
            workflow(&table, run).ok_or(KernelRejected(Reject::MissingRun))?,
        )
    }

    /// Change the run `key`.
    ///
    /// `decide` gets the run as it is and has the workflow ID to itself. If it says
    /// [`Step::Commit`], the run as it has left it is made durable, and `then` goes on with what
    /// it gave. That happens whether or not the caller is still there, and its answer is the
    /// caller's. If `decide` says something else, or fails, nothing happens.
    ///
    /// The next change of the workflow waits until `then` is done. So those who wait for a run hear
    /// of its changes in their order, as in v1.32.0, which tells them under the workflow's lock.
    /// `then` therefore can't change the workflow itself.
    ///
    /// **A change that closes the run** waits until the run's calls to others have come to their
    /// end ([`Residents::closing`]). Nobody has to say that before, because often only `decide`
    /// finds it out. If it has to wait, what it has decided is dropped, and `decide` is asked again
    /// about the run as it is after that. So `decide` does nothing but to change the run, or what
    /// is right as well if nothing comes of the change. The wait ends like the one for the lock
    /// ([`Logs::closing`]), and then nothing has happened.
    ///
    /// [`Residents::closing`]: crate::residents::Residents::closing
    async fn change<C, A, F>(
        self: &Arc<Self>,
        key: &ExecutionKey,
        decide: impl FnOnce(&mut WorkflowRun, &mut TransitionContext) -> Result<Step<C, A>> + Clone,
        then: impl FnOnce(Arc<Self>, C) -> F + Send + 'static,
    ) -> Result<A>
    where
        C: Send + 'static,
        A: Send + 'static,
        F: Future<Output = A> + Send + 'static,
    {
        self.ready().await?;
        let guard = self.lock(key).await?;
        self.change_locked(guard, key, decide, then).await
    }

    /// [`Self::change`] for a caller that has the lock of the workflow ID already.
    async fn change_locked<C, A, F>(
        self: &Arc<Self>,
        guard: IdGuard,
        key: &ExecutionKey,
        decide: impl FnOnce(&mut WorkflowRun, &mut TransitionContext) -> Result<Step<C, A>> + Clone,
        then: impl FnOnce(Arc<Self>, C) -> F + Send + 'static,
    ) -> Result<A>
    where
        C: Send + 'static,
        A: Send + 'static,
        F: Future<Output = A> + Send + 'static,
    {
        // What a caller brings can be large, and each future around this one would hold it as well.
        let change = self.change_in_turn(guard, key, decide, then, self.lock_to_close(key));
        Box::pin(change).await
    }

    /// [`Self::change_locked`] for a caller that has more to let go of while it waits. `in_line`
    /// is that wait. It is begun only if the change has to wait, and without the lock of the ID.
    async fn change_in_turn<C, A, F>(
        self: &Arc<Self>,
        guard: IdGuard,
        key: &ExecutionKey,
        decide: impl FnOnce(&mut WorkflowRun, &mut TransitionContext) -> Result<Step<C, A>> + Clone,
        then: impl FnOnce(Arc<Self>, C) -> F + Send + 'static,
        in_line: impl Future<Output = Result<(IdGuard, Hold)>>,
    ) -> Result<A>
    where
        C: Send + 'static,
        A: Send + 'static,
        F: Future<Output = A> + Send + 'static,
    {
        // Most callers have had it in memory just now, to find out whose run it is. So this seldom
        // reads, and what it reads is a run that has finished. The lock of the ID keeps only the
        // ID's last run there, and this can be an earlier one.
        let until_through = self.in_memory(key).await?;
        // This has the lock of the ID, and a call can need that before it is over. So here nobody
        // waits for one. If there is none, as for nearly all changes, one round is enough, and
        // nothing has to be copied for another.
        let closing = self.logs.residents().closing_now(id_of(key));
        let again = closing.is_none().then(|| decide.clone());
        let decided = match (self.round(guard, closing, key, decide)?, again) {
            (Some(decided), _) => decided,
            (None, Some(decide)) => {
                let (guard, closing) = in_line.await?;
                let decided = self.round(guard, Some(closing), key, decide)?;
                decided.context("a run waits for its calls a second time")?
            }
            (None, None) => bail!("a run without a call waits for one"),
        };
        match *decided {
            Step::Keep(answer) => Ok(answer),
            Step::Commit(change) => self.commit(change, until_through, then).await,
        }
    }

    /// What `decide` makes of the run `key` as it is now. `None` if that closes the run and this
    /// has no `closing`. Nothing is left of it then, the lock neither.
    fn round<C, A>(
        &self,
        guard: IdGuard,
        closing: Option<Hold>,
        key: &ExecutionKey,
        decide: impl FnOnce(&mut WorkflowRun, &mut TransitionContext) -> Result<Step<C, A>>,
    ) -> Result<Round<C, A>> {
        let Loaded { mut run, version } = self.loaded(key)?;
        let mut ctx = TransitionContext::new(key.clone(), version, self.engine.now());
        let had_closed = run.is_closed()?;
        let task_of = |run: &WorkflowRun, kind: WorkflowTaskType| -> Result<_> {
            let task = run
                .state()?
                .and_then(|it| it.pending_workflow_task.as_ref());
            let task = task.filter(|task| task.task_type == kind);
            Ok(task.map(|task| task.logical_seq))
        };
        let speculative = task_of(&run, WorkflowTaskType::Speculative)?;
        let done = match decide(&mut run, &mut ctx)? {
            Step::Keep(answer) => return Ok(Some(Box::new(Step::Keep(answer)))),
            Step::Commit(done) => done,
        };
        let guard = match (run.is_closed()?, closing) {
            // Calls can begin again while this is written.
            (false, _) => guard,
            (true, Some(closing)) => guard.closes_with(closing),
            (true, None) => return Ok(None),
        };
        let next = match had_closed {
            false => chains::next_run(self, &run)?,
            true => None,
        };
        let closed_at = match run.is_closed()? && !had_closed {
            true => run.state()?.and_then(|state| state.closed_at),
            false => None,
        };
        let is_kept =
            speculative.is_some() && task_of(&run, WorkflowTaskType::Normal)? == speculative;
        let kept = is_kept.then(|| run.take_state()).transpose()?.flatten();
        let new_lifecycle = run.lifecycle();
        let data = run.into_data();
        let (new_root_data, closed) = match closed_at {
            Some(closed_at) => (Vec::new(), Some((data, closed_at))),
            None => (data.encode_to_vec(), None),
        };
        let request = UpdateRequest {
            key: key.clone(),
            expected_execution_vt: version,
            new_lifecycle,
            new_root_data,
            tasks: ctx.take_staged_tasks(),
            resolved: ctx.take_resolved_tasks(),
            search_attributes: Vec::new(),
            visibility: None,
        };
        Ok(Some(Box::new(Step::Commit(Decided {
            guard,
            request,
            closed,
            next,
            kept: kept.map(Box::new),
            done,
        }))))
    }

    /// Make `change` durable, and go on with `then`. Its run is `pinned` until that is done, also if
    /// nobody waits for it any more.
    async fn commit<C, A, F>(
        self: &Arc<Self>,
        change: Decided<C>,
        pinned: Pinned,
        then: impl FnOnce(Arc<Self>, C) -> F + Send + 'static,
    ) -> Result<A>
    where
        C: Send + 'static,
        A: Send + 'static,
        F: Future<Output = A> + Send + 'static,
    {
        let Decided {
            guard,
            mut request,
            closed,
            next,
            kept,
            done,
        } = change;
        let fast = Arc::clone(self);
        carried_through(async move {
            let _until_told = (guard.clone(), pinned);
            // What the close leaves to do is begun one after the other, and the first of it can be
            // done before the last has begun.
            let mut closes = None;
            if let Some((mut data, closed_at)) = closed {
                let (_, run) = place(&request.key)?;
                let namespace = timers::namespace_of(&request.key)?;
                data.delete_at = fast.delete_at(namespace, run, closed_at).await?;
                request.new_root_data = data.encode_to_vec();
                closes = Some((request.key.clone(), fast.debt(&request.key)?));
            }
            let engine = &fast.engine;
            let written = async {
                match next {
                    Some(next) => engine.update_and_start(request, next).await,
                    None => engine.update_component(request).await,
                }
            };
            let (outcome, refused) = committing(guard, written).await;
            let closed = closes.map(|(key, owes)| {
                owes.done();
                key
            });
            if let Some(refused) = refused {
                return Err(refusal(refused));
            }
            match outcome? {
                CommitOutcome::Applied(_) => {
                    if let Some(key) = closed {
                        fast.engine.drop_timer(&key);
                    }
                    if let Some(state) = kept {
                        fast.waits.notify(state.run_key, state.last_event_id).await;
                        // v1.32.0 counts it here and not when the task ends.
                        fast.count(&[DispatchOp::RecordSpeculativeOutcome {
                            namespace_id: state.namespace_id,
                            committed: true,
                        }]);
                    }
                    Ok(then(fast, done).await)
                }
                CommitOutcome::Conflict => {
                    Err(anyhow!("a workflow has changed although its ID was locked"))
                }
            }
        })
        .await
    }

    /// Begin a run. `guard` has its workflow ID, and the ID is free for it. `command` starts it.
    ///
    /// `then` is called once the run is durable, and before anybody can change it.
    async fn begin<A: Send + 'static>(
        self: &Arc<Self>,
        guard: IdGuard,
        key: ExecutionKey,
        data: WorkflowData,
        command: Command,
        then: impl FnOnce(&Self, &WorkflowState) -> A + Send + 'static,
    ) -> Result<(WorkflowState, A)> {
        let fast = Arc::clone(self);
        carried_through(async move {
            let _until_told = guard.clone();
            let mut outcome = None;
            let runs = TypedEngine::<WorkflowRun>::new(fast.engine.clone());
            // Which run may follow which is decided already, by more than the engine knows.
            let started =
                runs.start_with(key, data, None, BusinessIdPolicy::default(), |run, ctx| {
                    let transition = decided(run, command.clone(), ctx);
                    let refused = transition.is_err();
                    outcome = Some(transition);
                    if refused {
                        return Err(ChasmError::FailedPrecondition("a refused start".to_owned()));
                    }
                    Ok(())
                });
            let (started, refused) = committing(guard, started).await;
            if let Some(refused) = refused {
                return Err(refusal(refused));
            }
            let transition = match (outcome, started) {
                (Some(Ok(transition)), Ok(started)) if started.created => transition,
                (Some(Err(error)), _) => return Err(error),
                (_, Err(error)) => return Err(error.into()),
                (_, Ok(_)) => {
                    return Err(anyhow!("a run has begun although its ID was locked"));
                }
            };
            let done = then(&fast, &transition.next_state);
            fast.tell(&transition).await;
            Ok((transition.next_state, done))
        })
        .await
    }

    /// Apply `command` to the run `key`, and give its state after that.
    async fn apply(
        self: &Arc<Self>,
        key: &ExecutionKey,
        command: Command,
    ) -> Result<WorkflowState> {
        self.apply_unless(key, command, |_| Ok(None)).await
    }

    /// Apply `command` to the run `key`, unless `answered` knows its answer. That is the state of
    /// a run in which the same request has done its work already, or a refusal.
    async fn apply_unless(
        self: &Arc<Self>,
        key: &ExecutionKey,
        command: Command,
        answered: impl Fn(&WorkflowRun) -> Result<Option<WorkflowState>>,
    ) -> Result<WorkflowState> {
        self.ready().await?;
        let guard = self.lock(key).await?;
        self.apply_locked(guard, key, command, answered).await
    }

    /// [`Self::apply_unless`] for a caller that has the lock of the workflow ID already.
    async fn apply_locked(
        self: &Arc<Self>,
        guard: IdGuard,
        key: &ExecutionKey,
        command: Command,
        answered: impl Fn(&WorkflowRun) -> Result<Option<WorkflowState>>,
    ) -> Result<WorkflowState> {
        self.change_locked(
            guard,
            key,
            |run, ctx| match answered(run)? {
                Some(state) => Ok(Step::Keep(state)),
                None => Ok(Step::Commit(decided(run, command, ctx)?)),
            },
            |fast, transition| async move {
                fast.tell(&transition).await;
                transition.next_state
            },
        )
        .await
    }

    /// Tell those who wait what a durable change of a run has brought, and count it.
    async fn tell(self: &Arc<Self>, transition: &Transition) {
        self.tell_events(&transition.next_state, &transition.history_events, None)
            .await;
        self.count(&transition.dispatch_ops);
    }

    /// Tell those who wait of `events`, with which a run has come to be in `state`. `answers` are
    /// a worker's to the queries that came with its task.
    async fn tell_events(
        self: &Arc<Self>,
        state: &WorkflowState,
        events: &[HistoryEvent],
        answers: Option<&QueryAnswers>,
    ) {
        self.updates.observe(state, events);
        self.settle_queries(state, answers);
        self.matching
            .keep(state.run_key, || state, |state, entry| needs(state, entry));
        self.waits.notify(state.run_key, state.last_event_id).await;
    }

    /// Count what the kernel wants counted. To find the name of a namespace can take a while, and
    /// the workflow's next change doesn't wait for that.
    fn count(&self, ops: &[DispatchOp]) {
        for op in ops {
            if let DispatchOp::RecordSpeculativeOutcome {
                namespace_id,
                committed,
            } = *op
            {
                counted(self.names.as_ref(), namespace_id, move |name| {
                    record_speculative_workflow_task_outcome(name, committed);
                });
            }
        }
    }

    /// The run `key`, for a call that only looks. It gets a run of its own, so it can take out of
    /// it what it wants to keep.
    async fn read<T>(
        &self,
        key: &ExecutionKey,
        look: impl FnOnce(&mut WorkflowRun) -> Result<T>,
    ) -> Result<T> {
        let _until_seen = self.in_memory(key).await?;
        look(&mut self.loaded(key)?.run)
    }

    async fn state(&self, key: &ExecutionKey) -> Result<WorkflowState> {
        self.read(key, take_state).await
    }

    /// Whose run `run_key` is. A key says that the run is on the fast path, but not in which log.
    async fn key_of(&self, run_key: RunKey) -> Result<ExecutionKey> {
        let found = self.logs.find(None, run_key).await;
        let found = found.map_err(|error| unfound(error, None))?;
        let (log, _until_seen) = found.ok_or(KernelRejected(Reject::MissingRun))?;
        let table = self.logs.residents().table(log);
        let resident = workflow(&table, run_key).ok_or(KernelRejected(Reject::MissingRun))?;
        resident.key().cloned().ok_or_else(|| not_loaded(run_key))
    }

    /// The last run of a workflow, in memory for as long as the answer lives ([`Logs::last_run`]).
    async fn find_last(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        guard: Option<&IdGuard>,
    ) -> Result<Option<(RunKey, Pinned)>> {
        let (namespace, log) = (
            namespace_id.0.to_string(),
            log_of(namespace_id, workflow_id),
        );
        let id = id_hash(&namespace, workflow_archetype(), &workflow_id.0);
        let last = self.logs.last_run(log, id, guard).await;
        last.map_err(|error| unfound(error, Some(&workflow_id.0)))
    }

    /// The last run of a workflow, whether or not it has closed. `guard` is the lock of its ID, and
    /// as long as the caller has that, `None` says that the ID is free.
    async fn last_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        guard: &IdGuard,
    ) -> Result<Option<(ExecutionKey, Loaded)>> {
        let last = self.find_last(namespace_id, workflow_id, Some(guard));
        let Some((run, _until_seen)) = last.await? else {
            return Ok(None);
        };
        let log = log_of(namespace_id, workflow_id);
        let table = self.logs.residents().table(log);
        let resident = table.get(run).ok_or_else(|| not_loaded(run))?;
        let key = resident.key().ok_or_else(|| not_loaded(run))?;
        Ok(Some((key.clone(), load(run, resident)?)))
    }

    /// The lock of the workflow ID that `start` wants to use, and the last run that has the ID.
    /// `key` is that of the run to begin.
    ///
    /// Both together have the time of one read. The starts of an ID come one after the other. If
    /// each had that time for its own look-up, a store without an answer would keep the last of
    /// them waiting as often as others are before it.
    async fn lock_to_start(
        &self,
        key: &ExecutionKey,
        start: &StartRequest,
    ) -> Result<(IdGuard, Option<(ExecutionKey, Loaded)>)> {
        let id = &start.workflow_id;
        let found = async {
            let guard = self.lock(key).await?;
            let last = self.last_run(start.namespace_id, id, &guard).await?;
            Ok((guard, last))
        };
        timeout(PATIENCE, found).await.unwrap_or_else(|_| {
            let message = format!(
                "nobody could say within {PATIENCE:?} whether workflow ID {} is free. Nothing was \
                 started. Try again in a few seconds",
                id.0
            );
            Err(tonic::Status::unavailable(message).into())
        })
    }

    /// A run's state and the bytes of its history, or `None` if there is no such run.
    ///
    /// These are the bytes that a workflow task gets as the size of its history, so a describe
    /// shows the same number. v1.32.0 has one counter for both (`ExecutionStats.HistorySize`,
    /// `describeworkflow/api.go:130 @ v1.32.0`).
    ///
    /// The callbacks of a run that has closed are as their last attempts have left them.
    pub async fn load_run(&self, run_key: RunKey) -> Result<Option<(WorkflowState, i64)>> {
        let found = async {
            let key = self.key_of(run_key).await?;
            // Its callbacks are found by it, so it stays until they are.
            let _until_shown = self.in_memory(&key).await?;
            let look = |run: &mut WorkflowRun| Ok((take_state(run)?, bytes_of_history(run)?));
            let (mut state, bytes) = self.read(&key, look).await?;
            self.find_callbacks(&state).await?;
            self.show_callbacks(&mut state)?;
            Ok((state, bytes))
        };
        unless_missing(found.await)
    }

    /// The events of a run after `after_event_id`, `limit` at most, and who caused each.
    pub async fn history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<(HistoryEvent, Option<EventPrincipal>)>> {
        let key = self.key_of(run_key).await?;
        let history = self.read(&key, |run| Ok(run.history()?)).await?;
        Ok(history
            .into_iter()
            .filter(|(event, _)| event.event_id > after_event_id)
            .take(limit)
            .collect())
    }

    /// The run that a client means: the one with `run_id`, or else the workflow's last one.
    pub async fn resolve(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunKey>> {
        let Some(run_id) = run_id else {
            let last = self.find_last(namespace_id, workflow_id, None).await?;
            return Ok(last.map(|(run, _)| run));
        };
        let key = execution_key(namespace_id, workflow_id, run_id);
        let Some(_until_seen) = unless_missing(self.in_memory(&key).await)? else {
            return Ok(None);
        };
        let (log, run) = place(&key)?;
        let is_one = workflow(&self.logs.residents().table(log), run).is_some();
        Ok(is_one.then_some(run))
    }
}

/// Carry `work` to its end, also if the caller stops waiting for it. But a change that no append
/// has had by then isn't made any more ([`WriteError::Abandoned`]).
async fn carried_through<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let waits = Arc::new(());
    // What is part of other such work has the caller of that one.
    let caller = CALLER.try_with(Weak::clone);
    let caller = caller.unwrap_or_else(|_| Arc::downgrade(&waits));
    let ended = tokio::spawn(CALLER.scope(caller, work).in_current_span()).await;
    drop(waits);
    match ended {
        Ok(result) => result,
        Err(ended) => match ended.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => Err(refusal(StopReason::ShuttingDown.into())),
        },
    }
}

/// What `resident` is as a workflow. If an earlier server has left it so, that is without what
/// v1.32.0 would have forgotten.
fn load(run: RunKey, resident: &Resident) -> Result<Loaded> {
    let root = resident.nodes().get(ROOT).ok_or_else(|| not_loaded(run))?;
    Ok(Loaded {
        run: read_root(run, root, resident.inherited())?,
        version: root.metadata.versioned_transition,
    })
}

/// What `root` says of the workflow's run `run`. If it is `inherited`, that is without what
/// v1.32.0 would have forgotten.
fn read_root(run: RunKey, root: &ChasmNode, inherited: bool) -> Result<WorkflowRun> {
    let data = WorkflowData::decode(root.data.as_deref().unwrap_or_default())
        .with_context(|| format!("run {} is damaged in memory", run.0))?;
    let mut run = WorkflowRun::from_data(data);
    if inherited {
        run.forget_volatile()?;
    }
    Ok(run)
}

/// Memory knows that the run exists, and nothing else of it.
fn not_loaded(run: RunKey) -> anyhow::Error {
    tonic::Status::unavailable(format!(
        "run {} isn't loaded yet. Try again in a few seconds",
        run.0
    ))
    .into()
}

/// What a client hears if nobody can say what a run is, or whether there is one. `workflow` is its
/// workflow ID, if the caller knows that.
fn unfound(error: LookupError, workflow: Option<&str>) -> anyhow::Error {
    let status = match (error, workflow) {
        (LookupError::Closed(error), _) => return refusal(error),
        (LookupError::Store(error), _) => tonic::Status::unavailable(error.to_string()),
        (LookupError::SetAside { run, why }, Some(workflow)) => tonic::Status::data_loss(format!(
            "run {} of workflow {workflow} is stored, but it can't be read: {why}",
            run.0
        )),
        (error @ LookupError::SetAside { .. }, None) => tonic::Status::data_loss(error.to_string()),
    };
    status.into()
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

/// The log that all runs of a workflow ID belong to.
fn log_of(namespace_id: NamespaceId, workflow_id: &WorkflowId) -> u8 {
    log_for(&namespace_id.0.to_string(), &workflow_id.0)
}

/// The workflow ID of a run, as memory and the store know it.
fn id_of(key: &ExecutionKey) -> IdHash {
    id_hash(&key.namespace_id, workflow_archetype(), &key.business_id)
}

fn state_of(run: &WorkflowRun) -> Result<&WorkflowState> {
    run.state()?
        .ok_or_else(|| KernelRejected(Reject::MissingRun).into())
}

/// [`state_of`] for a caller that keeps it, and is done with the run.
fn take_state(run: &mut WorkflowRun) -> Result<WorkflowState> {
    run.take_state()?
        .ok_or_else(|| KernelRejected(Reject::MissingRun).into())
}

/// The state of a run that hasn't closed. The kernel says so itself, but not everything that
/// happens to a run is a command of the kernel.
fn open_state(run: &WorkflowRun) -> Result<&WorkflowState> {
    let state = state_of(run)?;
    if state.is_open() {
        return Ok(state);
    }
    Err(KernelRejected(Reject::RunClosed(state.status)).into())
}

fn bytes_of_history(run: &WorkflowRun) -> Result<i64> {
    Ok(i64::try_from(run.history_bytes()?).unwrap_or(i64::MAX))
}

/// What the kernel makes of `command`. The run is that afterwards. If it is refused, nothing has
/// changed.
///
/// It is boxed because it takes some 17 KiB, and a build for tests gives each of its moves a place
/// of its own on the stack.
fn decided(
    run: &mut WorkflowRun,
    command: Command,
    ctx: &mut dyn MutableContext,
) -> Result<Box<Transition>> {
    run.apply(command, ctx).map(Box::new).map_err(rejection)
}

/// The kernel's refusal of a command, as the edge knows it from the normal engine.
fn rejection(error: WorkflowError) -> anyhow::Error {
    match error {
        WorkflowError::Rejected(reject) => KernelRejected(reject).into(),
        WorkflowError::Chasm(error) => error.into(),
    }
}

/// Whether `error` says that there is no such run.
fn is_missing(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(KernelRejected(Reject::MissingRun))
    )
}

fn unless_missing<T>(found: Result<T>) -> Result<Option<T>> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(error) if is_missing(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// What a client hears if the logs don't take its change.
fn refusal(error: WriteError) -> anyhow::Error {
    let message = error.to_string();
    let status = match error {
        WriteError::ChangeRefused(_) => tonic::Status::invalid_argument(message),
        WriteError::Abandoned => tonic::Status::cancelled(message),
        WriteError::Stopped(StopReason::UnknownFormat { .. }) => {
            tonic::Status::failed_precondition(message)
        }
        WriteError::Opening
        | WriteError::AppendsFailing(_)
        | WriteError::CopyUnread(_)
        | WriteError::Stopped(_) => tonic::Status::unavailable(message),
    };
    status.into()
}

/// Count something of a namespace, once its name is known. If it can't be had, nothing is counted,
/// as in the normal engine.
fn counted(
    names: Option<&Arc<dyn NexusNamespaceResolver>>,
    namespace_id: NamespaceId,
    count: impl FnOnce(&str) + Send + 'static,
) {
    let Some(names) = names.cloned() else {
        return;
    };
    tokio::spawn(async move {
        if let Ok(Some(name)) = found_in_time(names.name_for_id(namespace_id)).await {
            count(&name);
        }
    });
}
