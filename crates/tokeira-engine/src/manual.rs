//! A real service stack whose background progress is explicitly driven.
//!
//! The shared production builder still performs startup hydration and recovery.
//! Only its periodic drivers are omitted; request lanes, brokers and per-item
//! deadlines remain live on the caller's Tokio runtime.

use async_trait::async_trait;
use std::{collections::BTreeMap, sync::Arc};
use tokeira_clock::Clock;
use tokeira_edge::grpc::{
    operator_service::OperatorServiceGrpc, workflow_service::WorkflowServiceGrpc,
};
use tokeira_projection::{
    ImageRetries, ProjectionSink, Projector, ProjectorHome, ProjectorSupervisor,
};
use tokeira_runtime::{
    RuntimeShutdownHandle, ScheduleEngineConfig, ScheduleStore, TokeiraRuntime,
    manual::{RuntimePass, RuntimePasses},
    task_queue_config::RepositoryBackedTaskQueueConfigStore,
};
/// Isolated backing store for fixture host-layout perturbations.
pub use tokeira_storage::InMemoryStore;
use tokeira_storage::{ProjectionLog, RunRepository};
use tokeira_types::IdentitySource;
use tokio_util::sync::CancellationToken;

/// Services, independently driven passes and the cancellation/join owner.
#[derive(Debug)]
pub struct ManualStack {
    /// Direct WorkflowService implementation, with the ordinary admission graph.
    pub workflow: WorkflowServiceGrpc,
    /// Direct OperatorService implementation, sharing namespace and policy state.
    pub operator: OperatorServiceGrpc,
    // Fixtures for existing reserved aliases must seed the registry directly.
    // The public operator API rejects new registrations under those names.
    #[cfg(test)]
    pub(super) visibility: super::chasm_extensions::VisibilityQueryStore,
    /// Retained production pass state; no pass runs until explicitly called.
    pub passes: ManualPasses,
    /// Cancels on drop; explicit teardown or a retained observer joins tasks.
    pub tasks: TaskOwner,
    /// The start limit client starts consult, or `None` in mode `off`. No
    /// tick loop runs here, so it stays open unless the caller drives it.
    pub start_limit: Option<Arc<tokeira_runtime::StartLimit>>,
}

/// Build an isolated in-memory stack without autonomous background work.
///
/// The caller owns Tokio time: use a current-thread paused runtime and keep a
/// runnable sentinel to prevent implicit advancement while requests are parked.
pub async fn build_manual_stack(
    clock: Arc<dyn Clock>,
    identities: Arc<dyn IdentitySource>,
) -> anyhow::Result<ManualStack> {
    build_manual_stack_with_options(clock, identities, ManualOptions::default()).await
}

/// Explicit per-stack feature gates; infrastructure stays isolated in memory.
#[derive(Clone, Debug, Default)]
pub struct ManualOptions {
    /// Optional isolated backing store retained by fixtures that perturb host
    /// map layout between steps. Never share it between independent stacks.
    pub store: Option<InMemoryStore>,
    /// Enable completion-owned eager activity starts.
    pub eager_activities: bool,
    /// Build the standalone activity bridge with its timeout sweeper.
    pub standalone_activities: bool,
    /// Observe repository calls, with run/lease observation beneath the history
    /// notifier. Callers must scope construction, requests and passes under task keys.
    pub store_hook: Option<Arc<dyn tokeira_storage::test_hooks::StoreHook>>,
    /// Observe, retain or drop disposable notifications within this stack only.
    pub hint_gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
    /// `emergency.start_admission` for this stack; `on` by default, as in
    /// production.
    pub start_admission: super::StartAdmission,
    /// The stores of the standalone activities and of visibility, for a test that
    /// looks into them or lets another stack take over.
    #[cfg(test)]
    pub activity_stores: Option<super::chasm_extensions::ActivityStores>,
}

/// Build through the production graph with explicit fixture feature selection.
pub async fn build_manual_stack_with_options(
    clock: Arc<dyn Clock>,
    identities: Arc<dyn IdentitySource>,
    options: ManualOptions,
) -> anyhow::Result<ManualStack> {
    let mut config = super::TokeiraConfig::default();
    config.policy.compatibility.enable_activity_eager_execution = options.eager_activities;
    config.policy.compatibility.enable_standalone_activities = options.standalone_activities;
    config.emergency.start_admission = options.start_admission;
    let owner = TaskOwner::new(RuntimeShutdownHandle::manual());
    let construction =
        tokeira_runtime::construction::RuntimeConstruction::manual(identities, owner.observer())
            .with_store_hook(options.store_hook)
            .with_hint_gate(options.hint_gate);
    let result = super::build_in_memory_stack_with_construction(
        super::StackTransport::Embedded,
        Arc::new(config),
        options.store.unwrap_or_default(),
        false,
        super::ChasmExtensions {
            #[cfg(test)]
            test_storage: options
                .activity_stores
                .map(|(activities, visibility)| (activities as _, visibility)),
            ..Default::default()
        },
        None,
        clock,
        construction,
    )
    .await;
    match result {
        Ok(super::ConstructedStack::Embedded(mut stack)) => {
            let stack = stack
                .manual
                .take()
                .expect("manual builder retained direct services");
            // Transfer the cancellation obligation to the returned owner.
            owner.disarm();
            Ok(*stack)
        }
        Ok(_) => {
            owner.cancel_and_join().await;
            anyhow::bail!("manual construction returned a network stack")
        }
        Err(error) => {
            owner.cancel_and_join().await;
            Err(error)
        }
    }
}

/// The fixture's unique drop guard; observers may outlive it to verify joining.
#[derive(Debug)]
pub struct TaskOwner {
    handle: RuntimeShutdownHandle,
    armed: bool,
}

impl TaskOwner {
    /// Assign the drop obligation to one guard while allowing cloneable join observers.
    pub(super) fn new(handle: RuntimeShutdownHandle) -> Self {
        Self {
            handle,
            armed: true,
        }
    }
    fn disarm(mut self) {
        self.armed = false;
    }
    /// Keep a join observer when a fixture may be dropped or unwind.
    pub fn observer(&self) -> RuntimeShutdownHandle {
        self.handle.clone()
    }
    /// Cancel every task, including child attempts, and await their destruction.
    pub async fn cancel_and_join(&self) {
        self.handle.begin_shutdown();
        self.handle.join().await;
    }
}

impl Drop for TaskOwner {
    fn drop(&mut self) {
        if self.armed {
            self.handle.begin_shutdown();
        }
    }
}

#[async_trait]
trait Driver: Send {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds;
    async fn run_once(&mut self);
    async fn join_in_flight(&mut self) {}
}

/// Type-erased retained pass from the production graph, with no alternate logic.
pub struct ManualPass(Box<dyn Driver>);

impl std::fmt::Debug for ManualPass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManualPass").finish_non_exhaustive()
    }
}

impl ManualPass {
    /// Production wait bounds, including the wake sources that cut them short.
    pub fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        self.0.bounds()
    }

    /// Execute one production iteration immediately, without advancing time.
    pub async fn run_once(&mut self) {
        self.0.run_once().await;
    }
    /// Await only work this pass has already admitted.
    pub async fn join_in_flight(&mut self) {
        self.0.join_in_flight().await;
    }
}

#[async_trait]
impl<R: RunRepository + 'static> Driver for RuntimePass<R> {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        RuntimePass::bounds(self).clone()
    }
    async fn run_once(&mut self) {
        RuntimePass::run_once(self).await;
    }
    async fn join_in_flight(&mut self) {
        RuntimePass::join_in_flight(self).await;
    }
}

/// Pass handles for workflow/activity execution, discovery and read projections.
#[derive(Debug)]
pub struct ManualPasses {
    /// Timers: every 200 ms at a shard with due timers, else 1 s to 60 s apart, cut short by
    /// publications and timer deadlines. A pass looks only at the shards that a look is due for.
    pub timers: ManualPass,
    /// Workflow timeouts: 1 s fallback, cut short by tracking changes/deadlines.
    pub workflow_timeouts: ManualPass,
    /// Workflow-task timeouts: 1 s fallback plus tracked deadlines/notifications.
    pub workflow_task_timeouts: ManualPass,
    /// Activity timeouts and per-shard eligibility: 1 s fallback plus deadlines.
    pub activity_timeouts: ManualPass,
    /// Workflow/activity discovery: 1 s fallback plus demand/capacity/completions.
    pub discovery: ManualPass,
    /// Outbound: rounds 100 ms apart plus commits, completions, row and retry deadlines. A
    /// round reads the streams that are due: one with a row in its turn, else 1 s to 60 s
    /// apart. Attempts have a 60 s deadline; retry gates back off through 64 s.
    pub outbound: ManualPass,
    /// Sticky recovery: 1 s completion pacing at a shard with a sticky task, else 1 s to 60 s,
    /// cut short 1 s after such a task is written. Failure backoff goes through 32 s. Each
    /// storage read has a 1 s deadline; a full page is not timed out. A pass reads every shard.
    pub sticky: ManualPass,
    /// Projection: immediate while productive, 1 s idle, 100 ms–1 s failure backoff.
    /// Production's supervisor checks ownership every second.
    pub projection: ManualPass,
    /// Task-queue policy refresh: fixed 1 s cadence after startup hydration.
    pub policy_refresh: ManualPass,
    /// Schedules: a look for due ones every second, cut short by requests. A pass returns
    /// once every schedule it found only waits.
    pub schedules: ManualPass,
    /// Reconstruct outboxes from authoritative nodes; 30 s fallback.
    pub chasm_rebuild: Option<ManualPass>,
    /// Repair visibility from authoritative nodes; 30 s fallback.
    pub chasm_repair: Option<ManualPass>,
    /// Due CHASM timers; available only when a configured feature uses them.
    pub chasm_sweep: Option<ManualPass>,
}

impl ManualPasses {
    /// Retain the already constructed scanners after startup's rebuild completes.
    pub(super) fn attach_chasm(
        &mut self,
        rebuild: tokeira_runtime::chasm::OutboxRebuildScanner,
        repair: tokeira_runtime::chasm::VisibilityRepairScanner,
        sweeper: Option<tokeira_runtime::chasm::ChasmTimerSweeper>,
    ) {
        self.chasm_rebuild = Some(ManualPass(Box::new(ChasmRebuild(rebuild))));
        self.chasm_repair = Some(ManualPass(Box::new(ChasmRepair(repair))));
        self.chasm_sweep = sweeper.map(|sweeper| {
            let pass = sweeper.manual_pass(super::CHASM_TIMER_SWEEP_INTERVAL);
            ManualPass(Box::new(ChasmSweep { sweeper, pass }))
        });
    }

    /// Erase storage generics only after wiring every pass to the same constructed graph.
    pub(super) fn new<R, L, S, F, H>(
        passes: RuntimePasses<R>,
        supervisor: ProjectorSupervisor<L, F, H>,
        policy: Arc<RepositoryBackedTaskQueueConfigStore>,
        schedules: SchedulePass<R>,
        cancel: CancellationToken,
    ) -> Self
    where
        R: RunRepository + 'static,
        L: ProjectionLog + Clone + 'static,
        S: ProjectionSink + 'static,
        F: Fn() -> S + Clone + Send + Sync + 'static,
        H: Fn(u32) -> Option<ProjectorHome> + Send + Sync + 'static,
    {
        Self {
            timers: ManualPass(Box::new(passes.timers)),
            workflow_timeouts: ManualPass(Box::new(passes.workflow_timeouts)),
            workflow_task_timeouts: ManualPass(Box::new(passes.workflow_task_timeouts)),
            activity_timeouts: ManualPass(Box::new(passes.activity_timeouts)),
            discovery: ManualPass(Box::new(passes.discovery)),
            outbound: ManualPass(Box::new(passes.outbound)),
            sticky: ManualPass(Box::new(passes.sticky)),
            projection: ManualPass(Box::new(ProjectionPass {
                supervisor,
                running: BTreeMap::new(),
                cancel,
            })),
            policy_refresh: ManualPass(Box::new(PolicyPass(policy))),
            schedules: ManualPass(Box::new(schedules)),
            chasm_rebuild: None,
            chasm_repair: None,
            chasm_sweep: None,
        }
    }
}

struct ChasmRebuild(tokeira_runtime::chasm::OutboxRebuildScanner);
struct ChasmRepair(tokeira_runtime::chasm::VisibilityRepairScanner);
struct ChasmSweep {
    sweeper: tokeira_runtime::chasm::ChasmTimerSweeper,
    pass: tokeira_runtime::chasm::ChasmSweepPass,
}

#[async_trait]
impl Driver for ChasmRebuild {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: super::CHASM_REBUILD_INTERVAL,
            wakeups: &[],
            failure_backoff: None,
        }
    }
    async fn run_once(&mut self) {
        super::rebuild_outboxes_once(&self.0).await;
    }
}

#[async_trait]
impl Driver for ChasmRepair {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: super::VISIBILITY_REPAIR_INTERVAL,
            wakeups: &[],
            failure_backoff: None,
        }
    }
    async fn run_once(&mut self) {
        super::repair_visibility_once(&self.0).await;
    }
}

#[async_trait]
impl Driver for ChasmSweep {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: super::CHASM_TIMER_SWEEP_INTERVAL,
            wakeups: &["armed timer deadline", "earlier timer publication"],
            failure_backoff: None,
        }
    }
    async fn run_once(&mut self) {
        self.pass.plan(&self.sweeper);
        self.pass.run_once(&self.sweeper).await;
    }
}

/// The schedules that a node without a driver of its own can be told to work.
pub(super) struct SchedulePass<R> {
    pub(super) store: Arc<ScheduleStore>,
    pub(super) runtime: Arc<TokeiraRuntime<R>>,
}

#[async_trait]
impl<R: RunRepository + 'static> Driver for SchedulePass<R> {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: ScheduleEngineConfig::default().tick_interval,
            wakeups: &["accepted request", "full read of due schedules"],
            failure_backoff: None,
        }
    }
    async fn run_once(&mut self) {
        if let Err(error) = self.store.run_due(&self.runtime).await {
            tracing::warn!(%error, "the look for due schedules failed");
        }
    }
}

struct PolicyPass(Arc<RepositoryBackedTaskQueueConfigStore>);
#[async_trait]
impl Driver for PolicyPass {
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: std::time::Duration::from_secs(1),
            wakeups: &[],
            failure_backoff: None,
        }
    }
    async fn run_once(&mut self) {
        if let Err(error) = self.0.refresh_once().await {
            tracing::warn!(%error, "task-queue policy refresh failed");
        }
    }
}

// The production loop owns both for exactly one home acquisition.
// Manual passes must preserve the same lifetime across explicit calls.
struct HeldProjector<L, S> {
    generation: u64,
    projector: Projector<L, S>,
    retries: ImageRetries,
}

struct ProjectionPass<L, F, H, S> {
    supervisor: ProjectorSupervisor<L, F, H>,
    running: BTreeMap<u32, HeldProjector<L, S>>,
    cancel: CancellationToken,
}

#[async_trait]
impl<L, F, H, S> Driver for ProjectionPass<L, F, H, S>
where
    L: ProjectionLog + Clone + 'static,
    S: ProjectionSink + 'static,
    F: Fn() -> S + Clone + Send + Sync + 'static,
    H: Fn(u32) -> Option<ProjectorHome> + Send + Sync + 'static,
{
    fn bounds(&self) -> tokeira_runtime::manual::PassBounds {
        tokeira_runtime::manual::PassBounds {
            fallback: tokeira_projection::IDLE_PAUSE,
            wakeups: &[
                "productive pass completes immediately",
                "ownership cancellation",
            ],
            failure_backoff: Some(tokeira_projection::MAX_BACKOFF),
        }
    }

    async fn run_once(&mut self) {
        for partition in 0..self.supervisor.partitions {
            let Some(home) = (self.supervisor.homes)(partition) else {
                self.running.remove(&partition);
                continue;
            };
            if self
                .running
                .get(&partition)
                .is_some_and(|held| held.generation != home.generation)
            {
                self.running.remove(&partition);
            }
            let held = self
                .running
                .entry(partition)
                .or_insert_with(|| HeldProjector {
                    generation: home.generation,
                    projector: self.supervisor.projector(partition),
                    retries: ImageRetries::default(),
                });
            // The supervisor gives each projector an acquisition child token.
            // Preserve that fence and its cooperative drain on global shutdown.
            let cancel = home.cancel.child_token();
            if self.cancel.is_cancelled() {
                cancel.cancel();
            }
            let pass = held.projector.pass_with_retries(&cancel, &mut held.retries);
            tokio::pin!(pass);
            tokio::select! {
                _ = &mut pass => {},
                _ = self.cancel.cancelled() => {
                    cancel.cancel();
                    pass.await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
