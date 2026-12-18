//! Store-boundary scheduling after all fixture work has stopped running.
//!
//! The executor may drain wakes in any order; only an empty runnable accounting
//! set permits a choice. Store callbacks park outside backend locks. Owned late
//! attempts and delayed sends compete with store entries under origin-derived keys.

pub(super) mod faults;
mod priority;

use super::*;
use faults::{Choice, hint_key, named, runnable_key};
pub(super) use faults::{FaultCount, HintChoice};
use priority::PrioritySampler;
use std::{pin::Pin, sync::Mutex as StdMutex};
use tokeira_runtime::test_hooks::{
    HeldAttempt, Hint, HintDelivery, OperationKey, Rediscovery, StoreCall, StoreCompletion,
    StoreDecision, StoreFault, activity::TaskActivity, current_task,
};
use tokio::sync::oneshot;

/// One chronological record shared by calls, passes, stores and notifications.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Event {
    /// Arguments before entering the service adapter, including explicit metadata.
    Invoke {
        task: TaskKey,
        request: Box<RpcRequest>,
        metadata: Metadata,
    },
    /// A service reply or the distinct fixture-deadline result; never an expected value.
    Return {
        task: TaskKey,
        result: Result<Reply, HarnessError>,
    },
    /// Teardown dropped the caller future without manufacturing a service reply.
    CallCancelled(TaskKey),
    /// A retained pass beginning one explicit iteration.
    PassInvoke { task: TaskKey, kind: PassKind },
    /// Pass completion includes joining the children admitted by that iteration.
    PassReturn {
        task: TaskKey,
        observation: PassObservation,
    },
    /// A retained pass was cancelled before returning its observation.
    PassCancelled(TaskKey),
    /// Captured before a backend can be polled or acquire its locks.
    Enter(StoreCall),
    /// A caller disappeared before selection, so the backend was never polled.
    Cancelled(OperationKey),
    /// The complete ordered eligible set, including singleton decisions.
    Decision {
        runnable: Vec<OperationKey>,
        chosen: OperationKey,
    },
    /// Backend effects are independent of whether the caller receives success.
    Complete {
        call: StoreCall,
        completion: StoreCompletion,
    },
    /// Original send boundary, preserving sender identity and rediscovery metadata.
    HintSend(Hint),
    /// The owned original callback executed here, either inline or after selection.
    HintDeliver(Hint),
    /// Explicit delivery policy from the replay input, before disposing the send.
    HintChoice { hint: Hint, choice: HintChoice },
    /// The caller received a timeout; the unpolled owned attempt is now eligible.
    LateHeld(StoreCall),
    /// Actual late backend completion, distinct from the original timeout reply.
    LateComplete {
        call: StoreCall,
        completion: StoreCompletion,
    },
    /// Teardown dropped an unpolled attempt, so it cannot change authority.
    LateCancelled(OperationKey),
    /// Teardown disposed of an undelivered retained hint.
    HintCancelled(Hint),
}

#[derive(Debug, Default)]
struct State {
    admissions: BTreeMap<TaskKey, oneshot::Sender<()>>,
    parked: BTreeMap<(TaskKey, u64), (StoreCall, oneshot::Sender<()>)>,
    held: BTreeMap<(TaskKey, u64), (StoreCall, HeldAttempt)>,
    hints: BTreeMap<(TaskKey, u64), (Hint, HintDelivery)>,
    faults: BTreeMap<String, Choice>,
    claims: Vec<crate::replay::FaultChoice>,
    error: Option<HarnessError>,
    owner: Option<RuntimeShutdownHandle>,
    settled: Vec<oneshot::Sender<()>>,
    choices: Vec<u32>,
    canonical: Vec<u32>,
    max_choices: Option<u32>,
    sampler: Option<PrioritySampler>,
    trace: Vec<Event>,
}

struct Parked<'a> {
    scheduler: &'a Scheduler,
    key: OperationKey,
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        let mut state = self
            .scheduler
            .state
            .lock()
            .expect("scheduler lock poisoned");
        // A request deadline can cancel an entry before it is selected. Such a
        // call never reached the backend and must not remain a runnable choice.
        if state
            .parked
            .remove(&(self.key.task.clone(), self.key.ordinal))
            .is_some()
        {
            state.trace.push(Event::Cancelled(self.key.clone()));
        }
    }
}

/// A stack-local scheduler; retained work preserves its origin when inserted
/// beside store entries in the ordered decision set.
#[derive(Debug, Default)]
pub(super) struct Scheduler {
    activity: TaskActivity,
    state: Arc<StdMutex<State>>,
}

impl Scheduler {
    /// Retain explicit input without consuming entries for singleton decisions.
    pub(super) fn new(choices: Vec<u32>) -> Self {
        Self {
            state: Arc::new(StdMutex::new(State {
                choices,
                ..State::default()
            })),
            ..Self::default()
        }
    }

    /// A finite choice-depth limit is checked before releasing the next call.
    pub(super) fn bounded(self, max_choices: Option<u32>) -> Self {
        self.state
            .lock()
            .expect("scheduler lock poisoned")
            .max_choices = max_choices;
        self
    }

    /// Use seeded task priorities while retaining the same explicit replay vector.
    pub(super) fn sampled(seed: u64, changes: u32, horizon: u32) -> Result<Self, HarnessError> {
        Ok(Self {
            state: Arc::new(StdMutex::new(State {
                sampler: Some(PrioritySampler::new(seed, changes, horizon)?),
                ..State::default()
            })),
            ..Self::default()
        })
    }

    /// Snapshot only consumed indices, including zero defaults and modulo reduction.
    pub(super) fn choices(&self) -> Vec<u32> {
        self.state
            .lock()
            .expect("scheduler lock poisoned")
            .canonical
            .clone()
    }

    /// Snapshot chronological observations without reordering or normalization.
    pub(super) fn trace(&self) -> Vec<Event> {
        self.state
            .lock()
            .expect("scheduler lock poisoned")
            .trace
            .clone()
    }

    /// Append at the actual boundary; callers must not buffer causal observations.
    pub(super) fn record(&self, event: Event) {
        self.state
            .lock()
            .expect("scheduler lock poisoned")
            .trace
            .push(event);
    }

    /// The controller's polling is outside runnable accounting. It can keep
    /// paused time still without making an otherwise idle stack appear busy.
    pub(super) async fn drive<T>(
        &self,
        future: impl Future<Output = T>,
    ) -> Result<T, HarnessError> {
        let future = self.activity.track(future);
        tokio::pin!(future);
        let mut output = None;
        let mut polls = 0;
        loop {
            let generation = poll_fn(|cx| {
                polls += 1;
                if polls >= POLL_BUDGET {
                    return Poll::Ready(Err(fixture("scheduler executor poll budget exhausted")));
                }
                if output.is_none()
                    && let Poll::Ready(value) = future.as_mut().poll(cx)
                {
                    output = Some(value);
                }
                if let Some(generation) = self.activity.quiescent_generation() {
                    return Poll::Ready(Ok(generation));
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await?;
            // In the locked Tokio current-thread executor, yield_now defers this
            // waker until park_internal polls the driver and drains deferred
            // wakes (tokio/src/runtime/scheduler/current_thread/mod.rs @ 1.51.6).
            // Nothing wraps this await in a self-waking watchdog. A changed
            // generation invalidates the snapshot even if every newly woken
            // task has already parked again. This is a driver-turn handshake,
            // not a count of yields used as a proxy for idle work. The deferred
            // controller also prevents idle clock auto-advance during startup.
            // Separate accounting makes a spurious poll by an enclosing host
            // harmless: only Tokio's deferred wake can complete the handshake.
            TaskActivity::default()
                .track(tokio::task::yield_now())
                .await;
            if self.activity.quiescent_generation() != Some(generation) {
                continue;
            }
            if !self.release()?
                && let Some(output) = output.take()
            {
                return Ok(output);
            }
        }
    }

    fn release(&self) -> Result<bool, HarnessError> {
        let mut state = self.state.lock().expect("scheduler lock poisoned");
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        // Admit every overlap child, in scenario order, before choosing among
        // its store calls. Each admission drains to quiescence, making even
        // invocation and entry records independent of host launch order.
        if let Some((_, send)) = state.admissions.pop_first() {
            let _ = send.send(());
            return Ok(true);
        }
        if state.parked.is_empty() && state.held.is_empty() && state.hints.is_empty() {
            let settled = std::mem::take(&mut state.settled);
            drop(state);
            let released = !settled.is_empty();
            for waiter in settled {
                let _ = waiter.send(());
            }
            return Ok(released);
        }
        let runnable: Vec<_> = state
            .parked
            .keys()
            .chain(state.held.keys())
            .chain(state.hints.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|(task, ordinal)| OperationKey { task, ordinal })
            .collect();
        let index = if runnable.len() == 1 {
            0
        } else {
            let depth = state.canonical.len();
            if state
                .max_choices
                .is_some_and(|bound| depth >= bound as usize)
            {
                return Err(incomplete("schedule choice bound exhausted"));
            }
            let index = if let Some(sampler) = &mut state.sampler {
                sampler.choose(&runnable, depth)
            } else {
                let value = state.choices.get(depth).copied().unwrap_or(0);
                (u64::from(value) % runnable.len() as u64) as usize
            };
            state.canonical.push(index as u32);
            index
        };
        let chosen = runnable[index].clone();
        let key = (chosen.task.clone(), chosen.ordinal);
        state.trace.push(Event::Decision { runnable, chosen });
        if let Some((_, release)) = state.parked.remove(&key) {
            drop(state);
            release
                .send(())
                .expect("parked caller remains alive until selected");
        } else if let Some((hint, delivery)) = state.hints.remove(&key) {
            drop(state);
            delivery.deliver();
            self.record(Event::HintDeliver(hint));
        } else {
            let (call, attempt) = state.held.remove(&key).expect("selected held attempt");
            let owner = state.owner.clone().expect("held attempts require an owner");
            drop(state);
            let state = self.state.clone();
            let scope = owner.clone();
            let _task = owner.spawn(async move {
                let completion = scope.scope_task(key.0, attempt.run()).await;
                state
                    .lock()
                    .expect("scheduler lock poisoned")
                    .trace
                    .push(Event::LateComplete { call, completion });
            });
        }
        Ok(true)
    }

    /// Begin an overlap child only after its siblings have reached the barrier.
    pub(super) async fn admit(&self) {
        let (send, receive) = oneshot::channel();
        assert!(
            self.state
                .lock()
                .expect("scheduler lock poisoned")
                .admissions
                .insert(task(), send)
                .is_none()
        );
        receive.await.expect("scheduler retains admitted child");
    }

    /// Wait for the outer controller to exhaust runnable work and parked calls.
    /// This waiter must not itself drive the scheduler from inside tracked work.
    pub(super) async fn settle(&self) {
        let (send, receive) = oneshot::channel();
        self.state
            .lock()
            .expect("scheduler lock poisoned")
            .settled
            .push(send);
        receive.await.expect("scheduler retains settlement waiter");
    }
}

impl StoreHook for Scheduler {
    fn hold(&self, call: &StoreCall, attempt: HeldAttempt) -> bool {
        let mut state = self.state.lock().expect("scheduler lock poisoned");
        if state.owner.is_none() {
            return false;
        }
        let key = runnable_key("late", &call.key);
        assert!(
            state
                .held
                .insert((key.task, key.ordinal), (call.clone(), attempt))
                .is_none()
        );
        state.trace.push(Event::LateHeld(call.clone()));
        true
    }

    fn activity(&self) -> Option<TaskActivity> {
        Some(self.activity.clone())
    }

    fn before<'a, 'b, 'f>(
        &'a self,
        call: &'b StoreCall,
    ) -> Pin<Box<dyn Future<Output = StoreDecision> + Send + 'f>>
    where
        'a: 'f,
        'b: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            let (send, receive) = oneshot::channel();
            {
                let mut state = self.state.lock().expect("scheduler lock poisoned");
                if call
                    .key
                    .task
                    .0
                    .first()
                    .is_some_and(|root| matches!(root.label.as_str(), "@hint" | "@late"))
                {
                    state.error = Some(input("store task uses a reserved scheduler root"));
                }
                state.trace.push(Event::Enter(call.clone()));
                assert!(
                    state
                        .parked
                        .insert(
                            (call.key.task.clone(), call.key.ordinal),
                            (call.clone(), send)
                        )
                        .is_none(),
                    "operation keys must be unique"
                );
            }
            let _registration = Parked {
                scheduler: self,
                key: call.key.clone(),
            };
            receive.await.expect("scheduler retains parked call");
            match self
                .state
                .lock()
                .expect("scheduler lock poisoned")
                .faults
                .get(&named("store", &call.key))
            {
                Some(Choice::Store(fault)) => StoreDecision::Fault(*fault),
                _ => StoreDecision::Apply,
            }
        })
    }

    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        let mut state = self.state.lock().expect("scheduler lock poisoned");
        if let Some(Choice::Store(fault)) = state.faults.get(&named("store", &call.key))
            && completion.fault != Some(*fault)
        {
            state.error = Some(input(format!(
                "invalid fault {fault:?} for {}::{}",
                call.repository, call.method
            )));
        }
        state.trace.push(Event::Complete {
            call: call.clone(),
            completion: completion.clone(),
        });
    }

    fn synchronous(&self, call: &StoreCall, completion: &StoreCompletion) {
        // Synchronous trait methods have no suspension point. Their observation
        // is indivisible within the already selected task's execution interval.
        self.record(Event::Enter(call.clone()));
        self.after(call, completion);
    }
}

impl HintGate for Scheduler {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        let mut state = self.state.lock().expect("scheduler lock poisoned");
        state.trace.push(Event::HintSend(hint.clone()));
        if let Some(key) = hint_key(&hint)
            && let Some(Choice::Hint(choice)) = state.faults.get(&named("hint", &key)).copied()
        {
            if choice == HintChoice::Drop
                && matches!(hint.rediscovery, Rediscovery::AcquisitionOnly(_))
            {
                state.error = Some(input("acquisition-only hints cannot be dropped"));
                drop(state);
                delivery.deliver();
                self.record(Event::HintDeliver(hint));
                return;
            }
            state.trace.push(Event::HintChoice {
                hint: hint.clone(),
                choice,
            });
            match choice {
                HintChoice::Delay => {
                    let key = runnable_key("hint", &key);
                    assert!(
                        state
                            .hints
                            .insert((key.task, key.ordinal), (hint, delivery))
                            .is_none()
                    );
                    return;
                }
                HintChoice::Drop => return,
                HintChoice::Deliver => {}
            }
        }
        drop(state);
        delivery.deliver();
        self.record(Event::HintDeliver(hint));
    }
}

/// Missing identity is a fixture defect, never an executor-derived fallback key.
pub(super) fn task() -> TaskKey {
    current_task()
        .expect("fixture operations have task identities")
        .key()
        .clone()
}

/// Cancellation closes a witness interval even when a future never reaches its
/// return callback. This guard allocates no identity and makes no scheduling choice.
pub(super) struct Boundary<'a> {
    scheduler: Option<&'a Scheduler>,
    task: Option<TaskKey>,
    pass: bool,
}

impl<'a> Boundary<'a> {
    /// Install only after recording the matching invocation.
    pub(super) fn new(scheduler: Option<&'a Scheduler>, pass: bool) -> Self {
        Self {
            scheduler,
            task: scheduler.map(|_| task()),
            pass,
        }
    }

    /// A recorded return supersedes cancellation, including error replies.
    pub(super) fn returned(&mut self) {
        self.task = None;
    }
}

impl Drop for Boundary<'_> {
    fn drop(&mut self) {
        if let (Some(scheduler), Some(task)) = (self.scheduler, self.task.take()) {
            scheduler.record(if self.pass {
                Event::PassCancelled(task)
            } else {
                Event::CallCancelled(task)
            });
        }
    }
}

/// Preserve separate service metadata and local backstop deadlines. A local
/// timeout records FixtureDeadline, without inventing a returned service status.
pub(super) async fn invoke(
    scheduler: Option<&Scheduler>,
    adapter: &Adapter,
    request: RpcRequest,
    metadata: Metadata,
    service_deadline: Option<Instant>,
    local_deadline: Option<Instant>,
) -> Result<Reply, HarnessError> {
    if let Some(scheduler) = scheduler {
        scheduler.record(Event::Invoke {
            task: task(),
            request: Box::new(request.clone()),
            metadata: metadata.clone(),
        });
    }
    let mut boundary = Boundary::new(scheduler, false);
    let result = if let Some(deadline) = local_deadline {
        match tokio::time::timeout_at(
            deadline,
            adapter.invoke(request, metadata, service_deadline),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Ok(Reply::deadline_expired()),
        }
    } else {
        adapter.invoke(request, metadata, service_deadline).await
    };
    if let Some(scheduler) = scheduler {
        scheduler.record(Event::Return {
            task: task(),
            result: result.clone(),
        });
    }
    boundary.returned();
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::tests::run_paused;
    use std::future::pending;
    use tokeira_runtime::test_hooks::StoreAccess;

    async fn enter(scheduler: &Scheduler, label: &str) {
        scheduler
            .before(&StoreCall {
                origin: Some(TaskKey::root(label)),
                declared_runs: Vec::new(),
                participants_known: true,
                repository: "probe".into(),
                method: "read".into(),
                key: OperationKey {
                    task: TaskKey::root(label),
                    ordinal: 0,
                },
                access: StoreAccess::Read,
                resources: Vec::new(),
            })
            .await;
    }

    #[test]
    fn deferred_wakes_cannot_hide_runnable_work_at_a_decision() {
        run_paused(async || {
            let scheduler = Arc::new(Scheduler::default());
            let first = scheduler.clone();
            let first = tokio::spawn(
                scheduler
                    .activity
                    .track(async move { enter(&first, "first").await }),
            );
            let second = scheduler.clone();
            let second = tokio::spawn(scheduler.activity.track(async move {
                // This is runnable fixture work whose wake Tokio defers, rather
                // than a heuristic the controller may use to declare quiescence.
                for _ in 0..20 {
                    tokio::task::yield_now().await;
                }
                enter(&second, "second").await;
            }));
            scheduler
                .drive(async {
                    first.await.unwrap();
                    second.await.unwrap();
                })
                .await
                .unwrap();
            let trace = scheduler.trace();
            let runnable = trace
                .iter()
                .find_map(|event| match event {
                    Event::Decision { runnable, .. } => Some(runnable),
                    _ => None,
                })
                .unwrap();
            assert_eq!(runnable.len(), 2);
            assert_eq!(scheduler.choices(), [0]);
        });
    }

    #[test]
    fn explicit_advance_drains_due_timer_wakes_before_settling() {
        run_paused(async || {
            let scheduler = Arc::new(Scheduler::default());
            let timer_scheduler = scheduler.clone();
            let deadline = Instant::now() + Duration::from_secs(1);
            let timed = tokio::spawn(scheduler.activity.track(async move {
                let _ = tokio::time::timeout_at(deadline, pending::<()>()).await;
                enter(&timer_scheduler, "timer").await;
            }));
            scheduler.drive(async {}).await.unwrap();
            assert!(scheduler.trace().is_empty());
            scheduler
                .drive(tokio::time::advance(Duration::from_secs(1)))
                .await
                .unwrap();
            assert!(timed.is_finished());
            timed.await.unwrap();
            assert!(
                scheduler
                    .trace()
                    .iter()
                    .any(|event| matches!(event, Event::Decision { .. }))
            );
            assert_eq!(Instant::now(), deadline);
        });
    }
}
