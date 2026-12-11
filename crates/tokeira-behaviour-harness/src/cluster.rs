//! Test-only direct fixture over the complete production-built manual stack.
//! A runnable owned sentinel holds paused time still. All service futures share
//! the stack's cancellation/join boundary, including parked calls and overlaps.
mod adapter;
mod exploration;
mod scheduler;
#[cfg(test)]
mod tests;
mod witness;

use crate::{
    error::{FailureClass, FailureContext, HarnessError},
    rpc::{RpcRequest, RpcResponse},
    scenario::*,
};
use adapter::{Adapter, Reply};
use scheduler::{Event, Scheduler};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, poll_fn},
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokeira_engine::manual::{
    ManualOptions, ManualPass, ManualStack, TaskOwner, build_manual_stack,
    build_manual_stack_with_options,
};
use tokeira_proto::{common, history::HistoryEvent, taskqueue, workflowservice as api};
use tokeira_runtime::{
    RuntimeShutdownHandle,
    test_clock::TestClock,
    test_hooks::{HintGate, StoreHook, TaskIdentity, TaskKey, TaskSegment, in_task},
};
use tokeira_types::SeededIdentities;
use tokio::{
    sync::{Barrier, Mutex},
    task::JoinHandle,
    time::Instant,
};

// 100,000 polls give in-memory lanes and cancellation ample executor turns while
// bounding a stalled fixture without consulting host time or advancing virtual time.
const POLL_BUDGET: usize = 100_000;

// Keeping the caller runnable also protects startup, before its owner is returned.
// The poll limit is a host watchdog: exhaustion never changes logical time.
async fn drive<T>(future: impl Future<Output = T>) -> Result<T, HarnessError> {
    tokio::pin!(future);
    let mut polls = 0;
    poll_fn(|cx| {
        if let Poll::Ready(value) = future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        polls += 1;
        if polls >= POLL_BUDGET {
            return Poll::Ready(Err(fixture("executor poll budget exhausted")));
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}
// Nested service work must not install a second self-waking controller inside
// the tracked root. The outer scheduler owns all progress until this await ends.
async fn work<T>(
    scheduler: Option<&Scheduler>,
    future: impl Future<Output = T>,
) -> Result<T, HarnessError> {
    if scheduler.is_some() {
        Ok(future.await)
    } else {
        drive(future).await
    }
}

fn input(message: impl Into<String>) -> HarnessError {
    HarnessError::new(FailureClass::Input, message)
}
fn fixture(message: impl Into<String>) -> HarnessError {
    HarnessError::new(FailureClass::Fixture, message)
}
fn incomplete(message: impl Into<String>) -> HarnessError {
    HarnessError::new(FailureClass::Incomplete, message)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct PassObservation {
    kind: PassKind,
    fallback: Duration,
    wakeups: Vec<String>,
    failure_backoff: Option<Duration>,
}

#[derive(Clone, Debug, PartialEq)]
enum Observation {
    Pending(String),
    Completed { handle: String, reply: Reply },
    Pass(PassObservation),
    Advanced(u64),
    Overlap(Vec<Observation>),
    Quiescent { iterations: u32 },
}

#[derive(Debug)]
struct Slot {
    kind: Option<TaskKind>,
    deadline: Instant,
    consumed: bool,
    token: Option<Vec<u8>>,
    pending: Option<JoinHandle<Result<Reply, HarnessError>>>,
    reply: Option<Reply>,
    abandon_on_cancel: Option<String>,
}

#[derive(Debug)]
enum Prepared {
    Call(Box<Call>),
    Pass(PassKind),
}

#[derive(Debug)]
struct HistoryRead {
    events: Vec<HistoryEvent>,
    pages: Vec<Reply>,
}

/// Owns one isolated stack. Retain `observer()` before drop/unwind and join it.
#[derive(Debug)]
struct TestCluster {
    adapter: Adapter,
    passes: BTreeMap<PassKind, Arc<Mutex<ManualPass>>>,
    tasks: TaskOwner,
    _clock: Arc<TestClock>,
    setup: Setup,
    slots: BTreeMap<String, Slot>,
    origin: Instant,
    expected: Instant,
    elapsed_ns: u64,
    steps: u32,
    drain: DrainPolicy,
    completions: Vec<Observation>,
    context: FailureContext,
    history_tasks: TaskIdentity,
    scheduler: Option<Arc<Scheduler>>,
    host_store: tokeira_engine::manual::InMemoryStore,
    reverse_host: bool,
}

impl TestCluster {
    async fn new(scenario: &Scenario, seed: u64) -> Result<Self, HarnessError> {
        Self::with_store_hook(scenario, seed, None).await
    }

    async fn replay(case: &crate::replay::ReplayCase) -> Result<Self, HarnessError> {
        Self::scheduled(case, Scheduler::new(case.choices.clone())).await
    }

    async fn scheduled(
        case: &crate::replay::ReplayCase,
        scheduler: Scheduler,
    ) -> Result<Self, HarnessError> {
        if case.mode != case.scenario.setup.mode {
            return Err(input("replay mode mismatch"));
        }
        let scheduler = Arc::new(
            scheduler
                .with_faults(&case.fault_choices)?
                .bounded(case.schedule_bounds.map(|b| b.max_choices)),
        );
        Self::construct(
            &case.scenario,
            case.root_seed,
            Some(scheduler.clone()),
            Some(scheduler.clone()),
            Some(scheduler),
        )
        .await
    }

    async fn with_store_hook(
        scenario: &Scenario,
        seed: u64,
        hook: Option<Arc<dyn StoreHook>>,
    ) -> Result<Self, HarnessError> {
        Self::with_hooks(scenario, seed, hook, None).await
    }

    async fn with_hooks(
        scenario: &Scenario,
        seed: u64,
        hook: Option<Arc<dyn StoreHook>>,
        gate: Option<Arc<dyn HintGate>>,
    ) -> Result<Self, HarnessError> {
        Self::construct(scenario, seed, hook, gate, None).await
    }

    async fn construct(
        scenario: &Scenario,
        seed: u64,
        hook: Option<Arc<dyn StoreHook>>,
        gate: Option<Arc<dyn HintGate>>,
        scheduler: Option<Arc<Scheduler>>,
    ) -> Result<Self, HarnessError> {
        let key = task_key(scenario, seed, "construction", 0);
        let future = in_task(
            key,
            Box::pin(Self::build(scenario, seed, hook, gate, scheduler.clone())),
        );
        let result = if let Some(scheduler) = &scheduler {
            scheduler.drive(future).await.and_then(|value| value)
        } else {
            future.await
        };
        result.map_err(|mut error| {
            error.context = Some(Box::new(FailureContext {
                area: scenario.area.clone(),
                case: scenario.key.clone(),
                seed,
                step: 0,
                choices: scheduler.as_ref().map(|s| s.choices()).unwrap_or_default(),
                evidence: vec![],
            }));
            error
        })
    }

    async fn build(
        scenario: &Scenario,
        seed: u64,
        hook: Option<Arc<dyn StoreHook>>,
        gate: Option<Arc<dyn HintGate>>,
        scheduler: Option<Arc<Scheduler>>,
    ) -> Result<Self, HarnessError> {
        scenario.validate()?;
        if tokio::runtime::Handle::current().runtime_flavor()
            != tokio::runtime::RuntimeFlavor::CurrentThread
        {
            return Err(fixture(
                "direct fixtures require a current-thread paused runtime",
            ));
        }
        if !scenario.setup.mode.additional.is_empty() {
            return Err(input(format!(
                "unsupported feature modes: {:?}",
                scenario.setup.mode.additional
            )));
        }
        let origin = Instant::now();
        let clock = Arc::new(TestClock::new());
        let identities = Arc::new(SeededIdentities::new(seed));
        let host_store = tokeira_engine::manual::InMemoryStore::default();
        let options = ManualOptions {
            store: Some(host_store.clone()),
            eager_activities: scenario.setup.mode.eager_activities,
            standalone_activities: scenario.setup.mode.standalone_activities,
            store_hook: hook,
            hint_gate: gate,
            // A manual stack runs no tick loop, so its limit stays open and
            // admits every start, as the scenarios expect.
            start_admission: tokeira_engine::StartAdmission::On,
        };
        let built = if options.eager_activities
            || options.standalone_activities
            || options.store_hook.is_some()
            || options.hint_gate.is_some()
        {
            work(
                scheduler.as_deref(),
                build_manual_stack_with_options(clock.clone(), identities, options),
            )
            .await?
        } else {
            work(
                scheduler.as_deref(),
                build_manual_stack(clock.clone(), identities),
            )
            .await?
        };
        let ManualStack {
            workflow,
            operator,
            passes,
            tasks,
            start_limit: _,
        } = built.map_err(|e| fixture(e.to_string()))?;
        let observer = tasks.observer();
        if let Some(scheduler) = &scheduler {
            scheduler.bind_owner(observer.clone());
        }
        let sentinel = async {
            loop {
                tokio::task::yield_now().await;
            }
        };
        if scheduler.is_some() {
            // The sentinel cannot touch stack state. Its sole role is preventing
            // Tokio idle auto-advance, so it is owned but not runnable fixture work.
            let _sentinel = observer.track_join(tokio::spawn(sentinel));
        } else {
            let _sentinel = observer.spawn(sentinel);
        }
        let mut retained = BTreeMap::from([
            (PassKind::Timers, passes.timers),
            (PassKind::WorkflowTimeouts, passes.workflow_timeouts),
            (
                PassKind::WorkflowTaskTimeouts,
                passes.workflow_task_timeouts,
            ),
            (PassKind::ActivityTimeouts, passes.activity_timeouts),
            (PassKind::Discovery, passes.discovery),
            (PassKind::Outbound, passes.outbound),
            (PassKind::Sticky, passes.sticky),
            (PassKind::Projection, passes.projection),
            (PassKind::PolicyRefresh, passes.policy_refresh),
        ]);
        for (kind, pass) in [
            (PassKind::ChasmRebuild, passes.chasm_rebuild),
            (PassKind::ChasmRepair, passes.chasm_repair),
            (PassKind::ChasmSweep, passes.chasm_sweep),
        ] {
            if let Some(pass) = pass {
                retained.insert(kind, pass);
            }
        }
        let mut cluster = Self {
            adapter: Adapter {
                workflowservice: Arc::new(workflow),
                operatorservice: Arc::new(operator),
            },
            passes: retained
                .into_iter()
                .map(|(k, v)| (k, Arc::new(Mutex::new(v))))
                .collect(),
            tasks,
            _clock: clock,
            setup: scenario.setup.clone(),
            slots: BTreeMap::new(),
            origin,
            expected: origin,
            elapsed_ns: 0,
            steps: 0,
            drain: scenario.drain.clone(),
            completions: vec![],
            scheduler,
            host_store,
            reverse_host: false,
            history_tasks: TaskIdentity::new(task_key(scenario, seed, "observations", 0)),
            context: FailureContext {
                area: scenario.area.clone(),
                case: scenario.key.clone(),
                seed,
                step: 0,
                choices: vec![],
                evidence: vec![],
            },
        };
        let result = cluster
            .configure()
            .await
            .and_then(|()| cluster.check_time());
        if let Err(error) = result {
            return Err(error.with_teardown(cluster.shutdown().await));
        }
        Ok(cluster)
    }

    fn observer(&self) -> RuntimeShutdownHandle {
        self.tasks.observer()
    }

    async fn configure(&mut self) -> Result<(), HarnessError> {
        for request in self.setup.namespaces.clone() {
            if !matches!(request, RpcRequest::RegisterNamespace(_)) {
                return Err(input("namespace setup requires RegisterNamespace"));
            }
            self.setup_call(request).await?;
        }
        for request in self.setup.search_attributes.clone() {
            if !matches!(request, RpcRequest::AddSearchAttributes(_)) {
                return Err(input("search attribute setup requires AddSearchAttributes"));
            }
            self.setup_call(request).await?;
        }
        for queue in self.setup.queues.clone() {
            if queue.kind == TaskKind::Nexus {
                return Err(input("Nexus queue setup is not configured"));
            }
            self.setup_call(RpcRequest::UpdateTaskQueueConfig(
                api::UpdateTaskQueueConfigRequest {
                    namespace: queue.namespace,
                    task_queue: queue.name,
                    identity: "scenario-setup".into(),
                    task_queue_type: match queue.kind {
                        TaskKind::Workflow => 1,
                        TaskKind::Activity => 2,
                        TaskKind::Nexus => 3,
                    },
                    ..Default::default()
                },
            ))
            .await?;
        }
        Ok(())
    }

    async fn setup_call(&self, request: RpcRequest) -> Result<(), HarnessError> {
        let reply = work(
            self.scheduler.as_deref(),
            scheduler::invoke(
                self.scheduler.as_deref(),
                &self.adapter,
                request,
                Metadata::default(),
                None,
                None,
            ),
        )
        .await??;
        reply
            .outcome
            .map(|_| ())
            .map_err(|s| input(format!("setup rejected: {} {}", s.code, s.message)))
    }

    fn check_time(&self) -> Result<(), HarnessError> {
        if Instant::now() != self.expected {
            return Err(fixture(
                "Tokio time moved outside Advance (or the runtime is not paused)",
            ));
        }
        if self.observer().cancellation_token().is_cancelled() {
            return Err(fixture("owned task failed or fixture was cancelled"));
        }
        Ok(())
    }

    fn live(&self, handle: &str) -> Result<&Slot, HarnessError> {
        let slot = self
            .slots
            .get(handle)
            .ok_or_else(|| input(format!("unknown handle {handle}")))?;
        // Reply values remain observations after their call ends; only outstanding
        // calls and held task tokens carry a time-limited obligation.
        if slot.consumed
            || (slot.deadline <= self.expected && (slot.pending.is_some() || slot.token.is_some()))
        {
            return Err(input(format!("handle {handle} is no longer live")));
        }
        Ok(slot)
    }

    fn resolve(
        &self,
        mut request: RpcRequest,
        references: &[Reference],
    ) -> Result<RpcRequest, HarnessError> {
        if references.is_empty() {
            return Ok(request);
        }
        for reference in references {
            let value = match &reference.source {
                ReferenceSource::Identity { name } => prost_reflect::Value::String(
                    self.setup
                        .identities
                        .get(name)
                        .ok_or_else(|| input(format!("unknown identity {name}")))?
                        .clone(),
                ),
                ReferenceSource::Result { handle, field } => {
                    let slot = self.live(handle)?;
                    let reply = slot
                        .reply
                        .as_ref()
                        .ok_or_else(|| input(format!("handle {handle} is still pending")))?;
                    let response = reply
                        .outcome
                        .as_ref()
                        .map_err(|_| input(format!("handle {handle} returned a status")))?;
                    match field {
                        ResultField::RunId => {
                            let id = match response.as_ref() {
                                RpcResponse::StartWorkflowExecution(r) => &r.run_id,
                                RpcResponse::SignalWithStartWorkflowExecution(r) => &r.run_id,
                                RpcResponse::ResetWorkflowExecution(r) => &r.run_id,
                                _ => {
                                    return Err(input(format!(
                                        "handle {handle} is not a run result"
                                    )));
                                }
                            };
                            prost_reflect::Value::String(id.clone())
                        }
                        ResultField::TaskToken => {
                            if slot.kind.is_none() || slot.token.is_none() {
                                return Err(input(format!("handle {handle} is not a held task")));
                            }
                            let expected = response_kind(&request).or_else(|| {
                                matches!(request, RpcRequest::RecordActivityTaskHeartbeat(_))
                                    .then_some(TaskKind::Activity)
                            });
                            if expected.is_some() && slot.kind != expected {
                                return Err(input(format!("wrong task kind for {handle}")));
                            }
                            prost_reflect::Value::Bytes(
                                slot.token.clone().expect("validated task token").into(),
                            )
                        }
                    }
                }
            };
            request.bind(&reference.target, value).map_err(input)?;
        }
        Ok(request)
    }

    fn reserve(
        &mut self,
        mut call: Call,
        kind: Option<TaskKind>,
    ) -> Result<Prepared, HarnessError> {
        if call.handle.is_empty() || self.slots.contains_key(&call.handle) {
            return Err(input(format!("reused or empty handle {}", call.handle)));
        }
        if call.deadline_ns == 0 {
            return Err(input("call deadline must be positive"));
        }
        call.request = self.resolve(call.request, &call.references)?;
        adapter::request((), &call.metadata, None)?;
        // An omitted workflow timeout uses the declared setup bound. Explicit
        // negative requests still reach the service unchanged.
        let timeout = prost_types::Duration {
            seconds: (self.setup.execution_timeout_ns / 1_000_000_000) as i64,
            nanos: (self.setup.execution_timeout_ns % 1_000_000_000) as i32,
        };
        match &mut call.request {
            RpcRequest::StartWorkflowExecution(request) => {
                request.workflow_execution_timeout.get_or_insert(timeout);
            }
            RpcRequest::SignalWithStartWorkflowExecution(request) => {
                request.workflow_execution_timeout.get_or_insert(timeout);
            }
            RpcRequest::ExecuteMultiOperation(request) => {
                for operation in &mut request.operations {
                    if let Some(
                        api::execute_multi_operation_request::operation::Operation::StartWorkflow(
                            start,
                        ),
                    ) = &mut operation.operation
                    {
                        start.workflow_execution_timeout.get_or_insert(timeout);
                    }
                }
            }
            _ => {}
        }
        let deadline = self
            .expected
            .checked_add(Duration::from_nanos(call.deadline_ns))
            .ok_or_else(|| input("deadline overflow"))?;
        self.slots.insert(
            call.handle.clone(),
            Slot {
                kind,
                deadline,
                consumed: false,
                token: None,
                pending: None,
                reply: None,
                abandon_on_cancel: None,
            },
        );
        Ok(Prepared::Call(Box::new(call)))
    }

    fn prepare(&mut self, step: Step) -> Result<Prepared, HarnessError> {
        match step {
            Step::Call { call } => self.reserve(call, None),
            Step::Poll {
                task,
                worker,
                task_kind,
                namespace,
                queue,
                deadline_ns,
            } => {
                let identity = self
                    .setup
                    .identities
                    .get(&worker)
                    .ok_or_else(|| input(format!("unknown worker {worker}")))?
                    .clone();
                if !self
                    .setup
                    .queues
                    .iter()
                    .any(|q| q.namespace == namespace && q.name == queue && q.kind == task_kind)
                {
                    return Err(input("poll names an undeclared queue or wrong kind"));
                }
                let task_queue = Some(taskqueue::TaskQueue {
                    name: queue,
                    ..Default::default()
                });
                let request = match task_kind {
                    TaskKind::Workflow => {
                        RpcRequest::PollWorkflowTaskQueue(api::PollWorkflowTaskQueueRequest {
                            namespace,
                            identity,
                            task_queue,
                            ..Default::default()
                        })
                    }
                    TaskKind::Activity => {
                        RpcRequest::PollActivityTaskQueue(api::PollActivityTaskQueueRequest {
                            namespace,
                            identity,
                            task_queue,
                            ..Default::default()
                        })
                    }
                    TaskKind::Nexus => {
                        RpcRequest::PollNexusTaskQueue(api::PollNexusTaskQueueRequest {
                            namespace,
                            identity,
                            task_queue,
                            ..Default::default()
                        })
                    }
                };
                self.reserve(
                    Call {
                        handle: task,
                        request,
                        metadata: Metadata::default(),
                        send_deadline: true,
                        references: vec![],
                        deadline_ns,
                        pending: true,
                    },
                    Some(task_kind),
                )
            }
            Step::Respond {
                task,
                handle,
                mut response,
            } => {
                let slot = self.live(&task)?;
                let token = slot
                    .token
                    .clone()
                    .ok_or_else(|| input(format!("task {task} has no returned token")))?;
                let expected = response_kind(&response)
                    .ok_or_else(|| input("Respond requires a token-based worker response"))?;
                if slot.kind != Some(expected) {
                    return Err(input(format!("wrong task kind for {task}")));
                }
                bind_token(&mut response, token)?;
                let deadline_ns = u64::try_from((slot.deadline - self.expected).as_nanos())
                    .map_err(|_| input("deadline overflow"))?;
                let prepared = self.reserve(
                    Call {
                        handle,
                        request: response,
                        metadata: Metadata::default(),
                        send_deadline: true,
                        references: vec![],
                        deadline_ns,
                        pending: false,
                    },
                    None,
                )?;
                self.slots.get_mut(&task).expect("validated task").consumed = true;
                Ok(prepared)
            }
            Step::Heartbeat {
                task,
                handle,
                mut request,
                cancellation,
            } => {
                let slot = self.live(&task)?;
                if slot.kind != Some(TaskKind::Activity)
                    || !matches!(request, RpcRequest::RecordActivityTaskHeartbeat(_))
                {
                    return Err(input(
                        "Heartbeat requires a held activity and heartbeat request",
                    ));
                }
                bind_token(
                    &mut request,
                    slot.token
                        .clone()
                        .ok_or_else(|| input("activity poll is pending"))?,
                )?;
                let deadline_ns = u64::try_from((slot.deadline - self.expected).as_nanos())
                    .map_err(|_| input("deadline overflow"))?;
                let prepared = self.reserve(
                    Call {
                        handle,
                        request,
                        metadata: Metadata::default(),
                        send_deadline: true,
                        references: vec![],
                        deadline_ns,
                        pending: false,
                    },
                    None,
                )?;
                if cancellation == HeartbeatCancellation::Abandon
                    && let Prepared::Call(call) = &prepared
                {
                    self.slots
                        .get_mut(&call.handle)
                        .expect("reserved heartbeat")
                        .abandon_on_cancel = Some(task);
                }
                Ok(prepared)
            }
            Step::Pass { pass } => {
                if !self.passes.contains_key(&pass) {
                    return Err(input(format!("pass {pass:?} is unavailable in this mode")));
                }
                Ok(Prepared::Pass(pass))
            }
            _ => Err(input(
                "overlap children must be finite calls, polls, responses, heartbeats or passes",
            )),
        }
    }

    fn launch(
        &mut self,
        action: Prepared,
        barrier: Option<Arc<Barrier>>,
    ) -> JoinHandle<Result<Observation, HarnessError>> {
        let owner = self.observer();
        match action {
            Prepared::Call(call) => {
                let call = *call;
                let adapter = self.adapter.clone();
                let slot = self.slots.get_mut(&call.handle).expect("reserved call");
                let deadline = slot.deadline;
                let scheduler = self.scheduler.clone();
                let (finished, completion) = tokio::sync::oneshot::channel();
                let task = owner.spawn(async move {
                    if let Some(barrier) = barrier {
                        barrier.wait().await;
                        if let Some(scheduler) = &scheduler {
                            scheduler.admit().await;
                        }
                    }
                    let result = scheduler::invoke(
                        scheduler.as_deref(),
                        &adapter,
                        call.request,
                        call.metadata,
                        call.send_deadline.then_some(deadline),
                        Some(deadline),
                    )
                    .await;
                    let _ = finished.send(());
                    result
                });
                slot.pending = Some(task);
                let handle = call.handle;
                owner.spawn(async move {
                    if !call.pending {
                        // Completion is signalled even when the call failed; a
                        // dropped sender lets collect report the original panic.
                        let _ = completion.await;
                    }
                    Ok(Observation::Pending(handle))
                })
            }
            Prepared::Pass(kind) => {
                let pass = self.passes[&kind].clone();
                let scheduler = self.scheduler.clone();
                owner.spawn(async move {
                    if let Some(barrier) = barrier {
                        barrier.wait().await;
                        if let Some(scheduler) = &scheduler {
                            scheduler.admit().await;
                        }
                    }
                    if let Some(scheduler) = &scheduler {
                        scheduler.record(Event::PassInvoke {
                            task: scheduler::task(),
                            kind,
                        });
                    }
                    let mut boundary = scheduler::Boundary::new(scheduler.as_deref(), true);
                    let mut pass = pass.lock().await;
                    let bounds = pass.bounds();
                    pass.run_once().await;
                    pass.join_in_flight().await;
                    let observation = PassObservation {
                        kind,
                        fallback: bounds.fallback,
                        wakeups: bounds.wakeups.iter().map(|v| (*v).into()).collect(),
                        failure_backoff: bounds.failure_backoff,
                    };
                    if let Some(scheduler) = &scheduler {
                        scheduler.record(Event::PassReturn {
                            task: scheduler::task(),
                            observation: observation.clone(),
                        });
                    }
                    boundary.returned();
                    Ok(Observation::Pass(observation))
                })
            }
        }
    }

    async fn collect(&mut self) -> Result<(), HarnessError> {
        let mut abandoned = vec![];
        for (handle, slot) in &mut self.slots {
            if slot.pending.as_ref().is_some_and(JoinHandle::is_finished) {
                let reply = slot
                    .pending
                    .take()
                    .expect("finished task")
                    .await
                    .map_err(|e| fixture(format!("call {handle}: {e}")))??;
                slot.token = match reply.outcome.as_deref() {
                    Ok(RpcResponse::PollWorkflowTaskQueue(r)) => Some(r.task_token.clone()),
                    Ok(RpcResponse::PollActivityTaskQueue(r)) => Some(r.task_token.clone()),
                    Ok(RpcResponse::PollNexusTaskQueue(r)) => Some(r.task_token.clone()),
                    _ => None,
                }
                .filter(|token| !token.is_empty());
                self.completions.push(Observation::Completed {
                    handle: handle.clone(),
                    reply: reply.clone(),
                });
                if let Some(task) = &slot.abandon_on_cancel
                    && matches!(reply.outcome.as_deref(), Ok(RpcResponse::RecordActivityTaskHeartbeat(r)) if r.cancel_requested)
                {
                    abandoned.push(task.clone());
                }
                slot.reply = Some(reply);
            }
        }
        for task in abandoned {
            self.slots
                .get_mut(&task)
                .expect("validated heartbeat task")
                .consumed = true;
        }
        Ok(())
    }

    fn observed(&self, observation: Observation) -> Observation {
        match observation {
            Observation::Pending(ref handle) => self.slots[handle]
                .reply
                .clone()
                .map(|reply| Observation::Completed {
                    handle: handle.clone(),
                    reply,
                })
                .unwrap_or(observation),
            other => other,
        }
    }

    async fn step(&mut self, step: Step) -> Result<Observation, HarnessError> {
        if self.scheduler.is_some() {
            self.host_store.permute_host_maps(self.reverse_host).await;
        }
        let mut key = self.history_tasks.key().clone();
        *key.0.last_mut().expect("fixture key has a scope") = TaskSegment {
            label: "step".into(),
            ordinal: u64::from(self.steps),
        };
        let scheduler = self.scheduler.clone();
        let owner = self.observer();
        let future = owner.scope_task(key, Box::pin(self.execute(step)));
        let result = if let Some(scheduler) = &scheduler {
            scheduler.drive(future).await
        } else {
            drive(future).await
        };
        match result {
            Ok(Ok(observation)) => Ok(observation),
            error => {
                let mut error = match error {
                    Err(e) | Ok(Err(e)) => e,
                    Ok(Ok(_)) => unreachable!(),
                };
                self.context.step = self.steps;
                self.context.choices = scheduler.as_ref().map(|s| s.choices()).unwrap_or_default();
                error.context = Some(Box::new(self.context.clone()));
                Err(error.with_teardown(self.shutdown().await))
            }
        }
    }

    async fn execute(&mut self, step: Step) -> Result<Observation, HarnessError> {
        self.check_time()?;
        self.collect().await?;
        self.steps = self
            .steps
            .checked_add(1)
            .ok_or_else(|| incomplete("step count overflow"))?;
        if self.steps > self.drain.max_steps {
            return Err(incomplete("scenario step bound exhausted"));
        }
        let observation = match step {
            Step::Advance { by } => self.advance(by).await?,
            Step::Overlap { actions } => {
                if actions.len() < 2 {
                    return Err(input("Overlap requires at least two children"));
                }
                self.steps = self
                    .steps
                    .checked_add(actions.len() as u32)
                    .ok_or_else(|| incomplete("step count overflow"))?;
                if self.steps > self.drain.max_steps {
                    return Err(incomplete("overlap exceeds step bound"));
                }
                let mut passes = BTreeSet::new();
                let mut prepared = vec![];
                let mut actions: Vec<_> = actions.into_iter().enumerate().collect();
                // Every child observes the pre-barrier live set. Reserve consuming
                // responses last, so a sibling heartbeat/reference is not mistaken
                // for a use after completion merely because of its list position.
                actions.sort_by_key(|(_, action)| matches!(action, Step::Respond { .. }));
                for (index, action) in actions {
                    if let Step::Pass { pass } = &action
                        && !passes.insert(*pass)
                    {
                        return Err(input("one retained pass cannot overlap itself"));
                    }
                    prepared.push((index, self.prepare(action)?));
                }
                prepared.sort_by_key(|(index, _)| *index);
                let barrier = Arc::new(Barrier::new(prepared.len() + 1));
                if self.scheduler.is_some() && self.reverse_host {
                    prepared.reverse();
                }
                let mut tasks = BTreeMap::new();
                for (index, action) in prepared {
                    let task = if self.scheduler.is_some() {
                        let mut key = scheduler::task();
                        // Identity follows the scenario position even when the
                        // executor receives children in the opposite order.
                        key.0.push(TaskSegment {
                            label: "overlap".into(),
                            ordinal: index as u64,
                        });
                        let owner = self.observer();
                        // Scope only the spawn. Awaiting its handle here would
                        // strand siblings that have not reached the barrier.
                        #[allow(clippy::async_yields_async)]
                        let spawn = async { self.launch(action, Some(barrier.clone())) };
                        owner.scope_task(key, spawn).await
                    } else {
                        self.launch(action, Some(barrier.clone()))
                    };
                    tasks.insert(index, task);
                }
                barrier.wait().await;
                let mut completed = vec![];
                for task in tasks.into_values() {
                    completed.push(task.await.map_err(|e| fixture(e.to_string()))??);
                }
                if self.scheduler.is_some() {
                    self.settle().await;
                }
                self.collect().await?;
                Observation::Overlap(completed.into_iter().map(|o| self.observed(o)).collect())
            }
            Step::Quiesce {
                condition,
                passes,
                max_iterations,
                advance_ns,
                horizon_ns,
            } => {
                for pass in &passes {
                    if !self.passes.contains_key(pass) {
                        return Err(input(format!("pass {pass:?} is unavailable")));
                    }
                }
                let started = self.elapsed_ns;
                let mut iterations = 0;
                while !self.condition(&condition).await? {
                    if iterations >= max_iterations
                        || advance_ns > horizon_ns.saturating_sub(self.elapsed_ns - started)
                    {
                        return Err(incomplete("quiescence bound exhausted"));
                    }
                    for pass in &passes {
                        Box::pin(self.execute(Step::Pass { pass: *pass })).await?;
                    }
                    Box::pin(self.execute(Step::Advance {
                        by: Advance::Duration { nanos: advance_ns },
                    }))
                    .await?;
                    iterations += 1;
                }
                Observation::Quiescent { iterations }
            }
            action => {
                let prepared = self.prepare(action)?;
                let task = self.launch(prepared, None);
                let observation = task.await.map_err(|e| fixture(e.to_string()))??;
                self.settle().await;
                self.collect().await?;
                self.observed(observation)
            }
        };
        self.check_time()?;
        Ok(observation)
    }

    async fn settle(&self) {
        if let Some(scheduler) = &self.scheduler {
            scheduler.settle().await;
        } else {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
    }

    async fn advance(&mut self, by: Advance) -> Result<Observation, HarnessError> {
        let nanos = match by {
            Advance::Duration { nanos } => nanos,
            Advance::NextDeadline {} => {
                let next = self
                    .slots
                    .values()
                    .filter(|s| {
                        !s.consumed
                            && s.deadline > self.expected
                            && (s.pending.is_some() || s.token.is_some())
                    })
                    .map(|s| s.deadline)
                    .min()
                    .ok_or_else(|| input("no live deadline"))?;
                u64::try_from((next - self.expected).as_nanos())
                    .map_err(|_| input("deadline overflow"))?
            }
        };
        let elapsed = self
            .elapsed_ns
            .checked_add(nanos)
            .ok_or_else(|| incomplete("virtual horizon overflow"))?;
        if elapsed > self.drain.horizon_ns {
            return Err(incomplete("virtual horizon exhausted"));
        }
        self.expected = self
            .origin
            .checked_add(Duration::from_nanos(elapsed))
            .ok_or_else(|| input("clock overflow"))?;
        self.elapsed_ns = elapsed;
        tokio::time::advance(Duration::from_nanos(nanos)).await;
        self.settle().await;
        self.collect().await?;
        Ok(Observation::Advanced(nanos))
    }

    async fn condition(&mut self, condition: &Condition) -> Result<bool, HarnessError> {
        self.collect().await?;
        match condition {
            Condition::Completed { handle } => {
                let slot = self
                    .slots
                    .get(handle)
                    .ok_or_else(|| input(format!("unknown handle {handle}")))?;
                if slot.consumed {
                    return Err(input(format!("consumed handle {handle}")));
                }
                Ok(slot.reply.is_some())
            }
            Condition::CallsSettled {} => Ok(self.slots.values().all(|s| s.pending.is_none())),
            Condition::History {
                namespace,
                workflow_id,
                run_id,
                event_type,
                count,
            } => {
                let read = self
                    .scoped_history(namespace, workflow_id, run_id, 2)
                    .await?;
                if let Some(status) = read
                    .pages
                    .iter()
                    .find_map(|page| page.outcome.as_ref().err())
                {
                    return Err(input(format!(
                        "history condition rejected: {} {}",
                        status.code, status.message
                    )));
                }
                Ok(read
                    .events
                    .iter()
                    .filter(|e| e.event_type == *event_type)
                    .count()
                    >= *count)
            }
        }
    }

    async fn history(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        page_size: i32,
    ) -> Result<HistoryRead, HarnessError> {
        let future = self.scoped_history(namespace, workflow_id, run_id, page_size);
        let result = if let Some(scheduler) = &self.scheduler {
            scheduler.drive(future).await.and_then(|value| value)
        } else {
            future.await
        };
        result.map_err(|mut error| {
            if let Some(scheduler) = &self.scheduler {
                let mut context = self.context.clone();
                context.step = self.steps;
                context.choices = scheduler.choices();
                error.context = Some(Box::new(context));
            }
            error
        })
    }

    async fn scoped_history(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        page_size: i32,
    ) -> Result<HistoryRead, HarnessError> {
        self.history_tasks
            .child("history")
            .scope(self.read_history(namespace, workflow_id, run_id, page_size))
            .await
    }

    async fn read_history(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        page_size: i32,
    ) -> Result<HistoryRead, HarnessError> {
        if page_size <= 0 {
            return Err(input("history page size must be positive"));
        }
        let mut read = HistoryRead {
            events: vec![],
            pages: vec![],
        };
        let mut token = vec![];
        let mut seen = BTreeSet::new();
        loop {
            let reply = work(
                self.scheduler.as_deref(),
                scheduler::invoke(
                    self.scheduler.as_deref(),
                    &self.adapter,
                    RpcRequest::GetWorkflowExecutionHistory(
                        api::GetWorkflowExecutionHistoryRequest {
                            namespace: namespace.into(),
                            execution: Some(common::WorkflowExecution {
                                workflow_id: workflow_id.into(),
                                run_id: run_id.into(),
                            }),
                            maximum_page_size: page_size,
                            next_page_token: token,
                            ..Default::default()
                        },
                    ),
                    Metadata::default(),
                    None,
                    None,
                ),
            )
            .await??;
            match reply.outcome.as_deref() {
                Ok(RpcResponse::GetWorkflowExecutionHistory(response)) => {
                    if let Some(history) = &response.history {
                        read.events.extend(history.events.iter().cloned());
                    }
                    token = response.next_page_token.clone();
                }
                Err(_) => {
                    read.pages.push(reply);
                    return Ok(read);
                }
                _ => {
                    return Err(fixture(
                        "history adapter returned a different response kind",
                    ));
                }
            }
            read.pages.push(reply);
            if token.is_empty() {
                break;
            }
            if !seen.insert(token.clone()) {
                return Err(fixture("history repeated a pagination token"));
            }
            if read.pages.len() >= self.drain.max_steps as usize {
                return Err(incomplete("history pagination budget exhausted"));
            }
        }
        self.check_time()?;
        Ok(read)
    }

    async fn shutdown(&self) -> Result<(), HarnessError> {
        if let Some(scheduler) = &self.scheduler {
            scheduler.cancel_retained();
        }
        drive(self.tasks.cancel_and_join()).await?;
        if self.observer().remaining_tasks() != 0 {
            return Err(fixture("owned tasks survived teardown"));
        }
        if let Some(scheduler) = &self.scheduler {
            scheduler.check_faults()?;
            witness::check(&scheduler.trace()).map_err(|mut error| {
                let mut context = self.context.clone();
                context.choices = scheduler.choices();
                error.context = Some(Box::new(context));
                error
            })?;
        }
        Ok(())
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        if let Some(scheduler) = &self.scheduler {
            scheduler.cancel_retained();
        }
    }
}

fn task_key(scenario: &Scenario, seed: u64, label: &str, ordinal: u64) -> TaskKey {
    let mut key = TaskKey::root(format!("{}:{}:{seed}", scenario.area, scenario.key));
    key.0.push(TaskSegment {
        label: label.into(),
        ordinal,
    });
    key
}

fn response_kind(request: &RpcRequest) -> Option<TaskKind> {
    match request {
        RpcRequest::RespondWorkflowTaskCompleted(_)
        | RpcRequest::RespondWorkflowTaskFailed(_)
        | RpcRequest::RespondQueryTaskCompleted(_) => Some(TaskKind::Workflow),
        RpcRequest::RespondActivityTaskCompleted(_)
        | RpcRequest::RespondActivityTaskFailed(_)
        | RpcRequest::RespondActivityTaskCanceled(_) => Some(TaskKind::Activity),
        RpcRequest::RespondNexusTaskCompleted(_) | RpcRequest::RespondNexusTaskFailed(_) => {
            Some(TaskKind::Nexus)
        }
        _ => None,
    }
}
fn bind_token(request: &mut RpcRequest, token: Vec<u8>) -> Result<(), HarnessError> {
    match request {
        RpcRequest::RespondWorkflowTaskCompleted(r) => r.task_token = token,
        RpcRequest::RespondWorkflowTaskFailed(r) => r.task_token = token,
        RpcRequest::RespondQueryTaskCompleted(r) => r.task_token = token,
        RpcRequest::RespondActivityTaskCompleted(r) => r.task_token = token,
        RpcRequest::RespondActivityTaskFailed(r) => r.task_token = token,
        RpcRequest::RespondActivityTaskCanceled(r) => r.task_token = token,
        RpcRequest::RespondNexusTaskCompleted(r) => r.task_token = token,
        RpcRequest::RespondNexusTaskFailed(r) => r.task_token = token,
        RpcRequest::RecordActivityTaskHeartbeat(r) => r.task_token = token,
        _ => return Err(input("request has no worker task-token binding")),
    }
    Ok(())
}
