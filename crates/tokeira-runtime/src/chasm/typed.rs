//! The typed, component-keyed wrapper over the untyped [`Engine`] (Requirement
//! 6.1, 6.7; spec task 12.3).
//!
//! [`TypedEngine`] lets callers work in terms of a concrete
//! [`Component`](tokeira_chasm::Component) instead of untyped paths and bytes. It
//! is generic monomorphization, not runtime dispatch: there is no
//! `Box<dyn Component>` and no downcasting. It owns the **reload-and-rerun** loop
//! that the untyped engine cannot — on a fenced-commit [`CommitOutcome::Conflict`]
//! it reloads the latest state, re-runs the caller's mutation closure against it,
//! and retries, bounded by `max_commit_retries` (Requirement 9.5). Keeping the
//! closure here (not on the object-safe `Engine` trait) is what makes that loop
//! possible.

use std::{marker::PhantomData, sync::Arc};

use prost::Message as _;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, ComponentRef, Context, EngineComponent, ExecutionKey,
    MutableContext, RootComponent, SearchAttributeProvider, VersionedTransition,
    VisibilityContributor,
};

use super::{
    CommitOutcome, Engine, StartOutcome, StartRequest, UpdateOutcome, UpdateRequest,
    engine::{ChasmEngine, TransitionContext},
};

/// A component-typed view over a [`ChasmEngine`].
///
/// `C` is the concrete root component the caller operates on. The wrapper resolves
/// `C`'s archetype id from the engine registry, (de)serializes `C::Data` at the
/// node boundary, and runs the caller's typed closures inside a transition.
#[derive(Debug)]
pub struct TypedEngine<C> {
    engine: Arc<ChasmEngine>,
    _marker: PhantomData<fn() -> C>,
}

impl<C> TypedEngine<C>
where
    C: EngineComponent + RootComponent + SearchAttributeProvider + VisibilityContributor,
{
    /// Wrap an engine for component-typed access.
    pub fn new(engine: Arc<ChasmEngine>) -> Self {
        Self {
            engine,
            _marker: PhantomData,
        }
    }

    /// `C`'s archetype id, which registration fixed at engine build; an
    /// unregistered `C` is a wiring defect, not a caller error.
    fn archetype_id(&self) -> Result<u32, ChasmError> {
        self.engine.registry().archetype_id(C::FQN).ok_or_else(|| {
            ChasmError::Internal(format!("archetype `{}` is not registered", C::FQN))
        })
    }

    /// Resolve the current run for a business id into a root reference, so a caller
    /// that did not perform the start — or restarted since — can reach the
    /// execution again. Reads the authoritative current-run pointer, never the
    /// visibility projection. The current run may already be closed: the pointer
    /// follows the latest run for the id whatever its lifecycle, so read the state
    /// before assuming a live one. `None` when no run was ever started for the id
    /// under `C`'s archetype, or the current run was deleted. `namespace_id` is the
    /// string an [`ExecutionKey`] carries.
    pub async fn reference(
        &self,
        namespace_id: &str,
        business_id: &str,
    ) -> Result<Option<ComponentRef>, ChasmError> {
        let archetype_id = self.archetype_id()?;
        self.engine
            .current_reference(namespace_id, archetype_id, business_id)
            .await
    }

    /// Start a new execution rooted at a `C` carrying `data` (Requirement 6.1).
    pub async fn start(
        &self,
        key: ExecutionKey,
        data: C::Data,
        request_id: Option<String>,
        policy: BusinessIdPolicy,
    ) -> Result<StartOutcome, ChasmError> {
        let archetype_id = self.archetype_id()?;
        // Capture the creating transition's visibility snapshot from the initial
        // component before encoding, so a started-but-not-yet-updated execution is
        // still listable (Requirement 10.2).
        let component = C::from_data(data);
        let visibility = component.visibility_snapshot();
        let data = component.into_data().encode_to_vec();
        self.engine
            .start_execution(StartRequest {
                key,
                archetype_id,
                data,
                request_id,
                policy,
                visibility,
            })
            .await
    }

    /// Create and initialize a root in one atomic start transaction. The initializer
    /// runs only when policy admits a new run; returning an existing request/run
    /// never repeats it. A rejected initializer persists neither root nor pointer.
    /// A fenced create can re-run the initializer on pristine input up to the
    /// retry bound, so it must stage effects through the context rather than
    /// perform external effects. Staged tasks dispatch only after a winning commit.
    pub async fn start_with(
        &self,
        key: ExecutionKey,
        data: C::Data,
        request_id: Option<String>,
        policy: BusinessIdPolicy,
        mut initialize: impl FnMut(&mut C, &mut dyn MutableContext) -> Result<(), ChasmError> + Send,
    ) -> Result<StartOutcome, ChasmError> {
        let archetype_id = self.archetype_id()?;
        let request = StartRequest {
            key,
            archetype_id,
            data: data.encode_to_vec(),
            request_id,
            policy,
            visibility: None,
        };
        self.engine
            .start_with_initializer(request, move |request, ctx| {
                let data = C::Data::decode(request.data.as_slice()).map_err(|error| {
                    ChasmError::Validation(format!("decode initial component: {error}"))
                })?;
                let mut component = C::from_data(data);
                initialize(&mut component, ctx)?;
                let lifecycle = component.lifecycle_state(ctx);
                request.visibility = component.visibility_snapshot();
                request.data = component.into_data().encode_to_vec();
                Ok(lifecycle)
            })
            .await
    }

    /// Run a typed mutation inside a transition, reloading and re-running on a
    /// fenced-commit conflict up to the configured bound (Requirement 6.1, 9.5).
    ///
    /// `f` receives the materialized component and a [`MutableContext`]; its return
    /// value is threaded back out alongside the [`UpdateOutcome`]. The closure must
    /// be re-runnable (it may execute more than once under contention), so it takes
    /// `FnMut`.
    pub async fn update<R>(
        &self,
        reference: &ComponentRef,
        mut f: impl FnMut(&mut C, &mut dyn MutableContext) -> Result<R, ChasmError>,
    ) -> Result<(R, UpdateOutcome), ChasmError> {
        self.update_if(reference, |component, ctx| f(component, ctx).map(Some))
            .await
            .map(|result| result.expect("unconditional update always proposes a commit"))
    }

    /// As [`Self::update`], but a closure returning None discards all staged
    /// changes. An idempotent replay can then succeed on a closed snapshot
    /// without advancing its transition clock or attempting a forbidden write.
    pub async fn update_if<R>(
        &self,
        reference: &ComponentRef,
        mut f: impl FnMut(&mut C, &mut dyn MutableContext) -> Result<Option<R>, ChasmError>,
    ) -> Result<Option<(R, UpdateOutcome)>, ChasmError> {
        let attempts = self.engine.config().max_commit_retries.max(1);
        for _ in 0..attempts {
            let snapshot = self.engine.read_component(&reference.execution_key).await?;
            let data_bytes = snapshot.data.ok_or(ChasmError::ExecutionNotFound)?;
            let data = C::Data::decode(data_bytes.as_slice())
                .map_err(|e| super::engine::damaged_component(&e))?;
            let mut component = C::from_data(data);

            let mut ctx = TransitionContext::new(
                reference.execution_key.clone(),
                snapshot.execution_vt,
                self.engine.now(),
            );
            let Some(returned) = f(&mut component, &mut ctx)? else {
                return Ok(None);
            };

            // Compute derived outputs before consuming the component for its data.
            let lifecycle = component.lifecycle_state(&ctx);
            let search_attributes = component.search_attributes();
            let visibility = component.visibility_snapshot();
            let new_root_data = component.into_data().encode_to_vec();
            let tasks = ctx.take_staged_tasks();

            let request = UpdateRequest {
                key: reference.execution_key.clone(),
                expected_execution_vt: snapshot.execution_vt,
                new_root_data,
                new_lifecycle: lifecycle,
                tasks,
                resolved: ctx.take_resolved_tasks(),
                search_attributes,
                visibility,
            };
            match self.engine.update_component(request).await? {
                CommitOutcome::Applied(outcome) => return Ok(Some((returned, outcome))),
                CommitOutcome::Conflict => continue,
            }
        }
        Err(ChasmError::RetriesExhausted { attempts })
    }

    /// Start-if-absent, then update in the same call (Requirement 6.1, 6.2).
    ///
    /// Start and update commit separately: a successful start remains durable
    /// if the update fails. This helper uses the default business-id policy and
    /// proceeds to update after success or `BusinessIdConflict`; other start
    /// errors are returned. It does not provide an atomic create-and-update
    /// operation or accept per-request reuse/conflict policy.
    pub async fn update_with_start<R>(
        &self,
        key: ExecutionKey,
        initial: C::Data,
        request_id: Option<String>,
        f: impl FnMut(&mut C, &mut dyn MutableContext) -> Result<R, ChasmError>,
    ) -> Result<(R, UpdateOutcome), ChasmError> {
        // MVP: update-with-start always starts with the default policy
        // (AllowDuplicate/Fail). Per-request reuse/conflict plumbing for the
        // UpdateWithStart operation is a separate refinement (Requirement 6.2); the
        // activity Start path that consumes the request policy goes through `start`.
        match self
            .start(
                key.clone(),
                initial,
                request_id,
                BusinessIdPolicy::default(),
            )
            .await
        {
            Ok(_) | Err(ChasmError::BusinessIdConflict(_)) => {}
            Err(other) => return Err(other),
        }
        let archetype_id = self.archetype_id()?;
        // `update` reads the live state by execution key; the VT fields of this
        // reference are placeholders it does not consult.
        let reference = ComponentRef::new(
            key,
            archetype_id,
            VersionedTransition::default(),
            Vec::new(),
            VersionedTransition::default(),
        );
        self.update(&reference, f).await
    }

    /// Run a read-only closure against a snapshot of the component (Requirement
    /// 6.1, 5.3). No dirty nodes, no tasks, no mutation.
    pub async fn read<R>(
        &self,
        reference: &ComponentRef,
        f: impl FnOnce(&C, &dyn Context) -> Result<R, ChasmError>,
    ) -> Result<R, ChasmError> {
        let snapshot = self.engine.read_component(&reference.execution_key).await?;
        let data_bytes = snapshot.data.ok_or(ChasmError::ExecutionNotFound)?;
        let data = C::Data::decode(data_bytes.as_slice())
            .map_err(|e| super::engine::damaged_component(&e))?;
        let component = C::from_data(data);
        let ctx = TransitionContext::new(
            reference.execution_key.clone(),
            snapshot.execution_vt,
            self.engine.now(),
        );
        f(&component, &ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use tokeira_chasm::{
        BusinessIdPolicy, ChasmError, Component, Context, ContextMetadata, ExecutionKey,
        FieldRegistry, Lifecycle, LifecycleState, MutableContext, Registry, RootComponent,
        SearchAttributeProvider, SearchAttributes, Staleness, TaskKind, TerminateReason,
        VisibilityContributor, VisibilitySnapshot,
    };
    use tokeira_storage::InMemoryChasmNodeStore;

    use super::TypedEngine;
    use crate::chasm::{
        Engine, PollRequest,
        engine::{
            ChasmEngine, ChasmEngineConfig, CollectingDispatchSink, CollectingVisibilitySink,
        },
    };

    // A minimal proto data payload for the test root component.
    #[derive(Clone, PartialEq, ::prost::Message)]
    struct CounterData {
        #[prost(int32, tag = "1")]
        counter: i32,
        #[prost(bool, tag = "2")]
        done: bool,
    }

    // A minimal root component: a counter that closes when `done` is set. It
    // implements the traits by hand (the derive macro is exercised in Layer 3);
    // only the data, lifecycle, and the engine/visibility bridges matter here.
    struct Counter {
        data: CounterData,
        meta: ContextMetadata,
    }

    impl Lifecycle for Counter {
        fn lifecycle_state(&self, _ctx: &dyn Context) -> LifecycleState {
            if self.data.done {
                LifecycleState::Completed
            } else {
                LifecycleState::Running
            }
        }
    }

    impl Component for Counter {
        type Data = CounterData;
        const FQN: &'static str = "test.counter";
        fn fields(&self) -> FieldRegistry<'_> {
            FieldRegistry::new(&[])
        }
    }

    impl RootComponent for Counter {
        fn terminate(
            &mut self,
            _ctx: &mut dyn MutableContext,
            _reason: &TerminateReason,
        ) -> Result<(), ChasmError> {
            self.data.done = true;
            Ok(())
        }
        fn context_metadata(&self) -> &ContextMetadata {
            &self.meta
        }
    }

    impl super::EngineComponent for Counter {
        fn from_data(data: CounterData) -> Self {
            Self {
                data,
                meta: ContextMetadata::default(),
            }
        }
        fn into_data(self) -> CounterData {
            self.data
        }
    }

    impl SearchAttributeProvider for Counter {
        fn search_attributes(&self) -> SearchAttributes {
            vec![(
                "ExecutionStatus".to_owned(),
                if self.data.done {
                    "Completed"
                } else {
                    "Running"
                }
                .to_owned(),
            )]
        }
    }

    impl VisibilityContributor for Counter {
        fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
            let (status, lifecycle) = if self.data.done {
                ("Completed", LifecycleState::Completed)
            } else {
                ("Running", LifecycleState::Running)
            };
            Some(VisibilitySnapshot {
                status_keyword: status.to_owned(),
                lifecycle_state: lifecycle,
                execution_type: Some(Counter::FQN.to_owned()),
                task_queue: None,
                start_time_unix_nanos: None,
                execution_time_unix_nanos: None,
                close_time_unix_nanos: None,
                search_attributes: Default::default(),
                memo: Default::default(),
            })
        }
    }

    struct CounterEffect;
    impl tokeira_chasm::SideEffectTaskHandler for CounterEffect {
        type Component = Counter;
        type Task = crate::chasm::test_support::Work<true>;
        fn validate(
            &self,
            _: &Counter,
            _: &Self::Task,
            _: &dyn Context,
        ) -> tokeira_chasm::TaskValidity {
            tokeira_chasm::TaskValidity::Valid
        }
        fn on_outcome(
            &self,
            _: &mut Counter,
            _: &Self::Task,
            _: &tokeira_chasm::TaskOutcome,
            _: &mut dyn MutableContext,
        ) -> Result<(), ChasmError> {
            Ok(())
        }
    }
    struct CounterPure;
    impl tokeira_chasm::PureTaskHandler for CounterPure {
        type Component = Counter;
        type Task = crate::chasm::test_support::Work<false>;
        fn validate(
            &self,
            _: &Counter,
            _: &Self::Task,
            _: &dyn Context,
        ) -> tokeira_chasm::TaskValidity {
            tokeira_chasm::TaskValidity::Valid
        }
        fn execute(
            &self,
            _: &mut Counter,
            _: &Self::Task,
            _: &mut dyn MutableContext,
        ) -> Result<(), ChasmError> {
            Ok(())
        }
    }

    struct Fixture {
        engine: Arc<ChasmEngine>,
        dispatch: Arc<CollectingDispatchSink>,
        visibility: Arc<CollectingVisibilitySink>,
    }

    fn fixture() -> Fixture {
        let mut builder = Registry::builder();
        builder
            .register_root::<Counter>("test")
            .expect("register")
            .register_reserved_side_effect_task("test", 11, CounterEffect)
            .unwrap()
            .register_reserved_pure_task("test", 20, CounterPure)
            .unwrap();
        let registry = Arc::new(builder.build());
        let dispatch = Arc::new(CollectingDispatchSink::default());
        let visibility = Arc::new(CollectingVisibilitySink::default());
        let engine = ChasmEngine::new(
            Arc::new(InMemoryChasmNodeStore::new()),
            registry,
            dispatch.clone(),
            visibility.clone(),
        )
        .with_config(ChasmEngineConfig {
            max_commit_retries: 8,
        });
        Fixture {
            engine: Arc::new(engine),
            dispatch,
            visibility,
        }
    }

    fn key() -> ExecutionKey {
        ExecutionKey::new("ns", "counter-1", "run-1")
    }

    #[tokio::test]
    async fn atomic_start_initializes_tasks_once_and_rejection_writes_nothing() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let rejected = typed
            .start_with(
                key(),
                CounterData::default(),
                Some("request".into()),
                BusinessIdPolicy::default(),
                |component, ctx| {
                    component.data.counter = 9;
                    ctx.add_task(TaskKind::SideEffect, 11, vec![], None)?;
                    Err(ChasmError::FailedPrecondition("attach rejected".into()))
                },
            )
            .await;
        assert!(matches!(rejected, Err(ChasmError::FailedPrecondition(_))));
        assert!(fx.engine.root_node(&key()).await.unwrap().is_none());
        let id = fx.engine.registry().archetype_id(Counter::FQN).unwrap();
        assert!(
            fx.engine
                .current_run("ns", id, "counter-1")
                .await
                .unwrap()
                .is_none()
        );
        assert!(fx.dispatch.dispatched.lock().unwrap().is_empty());

        let created = typed
            .start_with(
                key(),
                CounterData::default(),
                Some("request".into()),
                BusinessIdPolicy::default(),
                |component, ctx| {
                    component.data.counter = 7;
                    ctx.add_task(TaskKind::SideEffect, 11, vec![], None)?;
                    ctx.add_task(TaskKind::Pure, 20, vec![], Some(9_000))
                },
            )
            .await
            .unwrap();
        assert!(created.created);
        assert_eq!(
            created
                .reference
                .execution_versioned_transition
                .transition_count,
            1
        );
        assert_eq!(fx.engine.armed_timer(&key()), Some(9_000));
        assert_eq!(fx.dispatch.dispatched.lock().unwrap().len(), 1);
        assert_eq!(
            typed
                .read(&created.reference, |component, _| Ok(component
                    .data
                    .counter))
                .await
                .unwrap(),
            7
        );
        let existing = typed
            .start_with(
                ExecutionKey::new("ns", "counter-1", "different-run"),
                CounterData::default(),
                Some("request".into()),
                BusinessIdPolicy::default(),
                |_, _| panic!("idempotent start must not initialize again"),
            )
            .await
            .unwrap();
        assert!(!existing.created);
        assert_eq!(
            existing.reference.execution_key,
            created.reference.execution_key
        );
        assert_eq!(fx.dispatch.dispatched.lock().unwrap().len(), 1);
    }

    async fn racing_starts(
        same_request: bool,
        conflict: tokeira_chasm::BusinessIdConflictPolicy,
        superseding: bool,
        close_on_start: bool,
    ) {
        let fx = fixture();
        if superseding {
            TypedEngine::<Counter>::new(fx.engine.clone())
                .start_with(
                    key(),
                    CounterData::default(),
                    Some("old-request".into()),
                    BusinessIdPolicy::default(),
                    |component, _| {
                        component.data.done = true;
                        Ok(())
                    },
                )
                .await
                .unwrap();
        }
        let barrier = Arc::new(Barrier::new(2));
        let mut starts = Vec::new();
        for run in ["one", "two"] {
            let engine = fx.engine.clone();
            let barrier = barrier.clone();
            let handle = tokio::runtime::Handle::current();
            // The initializer can't await, so each start blocks a thread in the barrier and needs
            // one of its own. As tasks, one worker could take both and block with the second in
            // its queue, while the other worker sleeps.
            let start = async move {
                TypedEngine::<Counter>::new(engine)
                    .start_with(
                        ExecutionKey::new("ns", "counter-1", run),
                        CounterData::default(),
                        Some(if same_request { "same-request" } else { run }.into()),
                        BusinessIdPolicy {
                            conflict,
                            reuse: if close_on_start {
                                tokeira_chasm::BusinessIdReusePolicy::RejectDuplicate
                            } else {
                                tokeira_chasm::BusinessIdReusePolicy::AllowDuplicate
                            },
                        },
                        move |component, ctx| {
                            barrier.wait();
                            component.data.counter = 42;
                            component.data.done = close_on_start;
                            ctx.add_task(TaskKind::SideEffect, 11, vec![], None)
                        },
                    )
                    .await
            };
            starts.push(tokio::task::spawn_blocking(move || handle.block_on(start)));
        }
        let first = starts.remove(0).await.unwrap();
        let second = starts.remove(0).await.unwrap();
        let (winner, loser) = if first.as_ref().is_ok_and(|outcome| outcome.created) {
            (first.unwrap(), second)
        } else {
            (second.unwrap(), first)
        };
        assert!(winner.created);
        if same_request
            || (!close_on_start && conflict == tokeira_chasm::BusinessIdConflictPolicy::UseExisting)
        {
            let loser = loser.unwrap();
            assert!(!loser.created);
            assert_eq!(
                winner.reference.execution_key,
                loser.reference.execution_key
            );
        } else if conflict == tokeira_chasm::BusinessIdConflictPolicy::TerminateExisting
            && !close_on_start
        {
            assert!(matches!(loser, Err(ChasmError::Unsupported(_))));
        } else {
            assert!(
                matches!(loser, Err(ChasmError::BusinessIdAlreadyStarted { run_id, request_id, .. }) if run_id == winner.reference.execution_key.run_id && request_id == run_id)
            );
        }
        assert_eq!(
            winner
                .reference
                .execution_versioned_transition
                .transition_count,
            1
        );
        let loser_run = if winner.reference.execution_key.run_id == "one" {
            "two"
        } else {
            "one"
        };
        assert!(matches!(
            fx.engine
                .read_component(&ExecutionKey::new("ns", "counter-1", loser_run))
                .await,
            Err(ChasmError::ExecutionNotFound)
        ));
        assert_eq!(
            TypedEngine::<Counter>::new(fx.engine.clone())
                .read(&winner.reference, |component, _| Ok(component.data.counter))
                .await
                .unwrap(),
            42
        );
        assert_eq!(fx.dispatch.dispatched.lock().unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_atomic_starts_with_same_request_return_one_initialized_run() {
        racing_starts(
            true,
            tokeira_chasm::BusinessIdConflictPolicy::Fail,
            false,
            false,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_starts_re_evaluate_conflict_policy_for_winner() {
        for policy in [
            tokeira_chasm::BusinessIdConflictPolicy::Fail,
            tokeira_chasm::BusinessIdConflictPolicy::UseExisting,
            tokeira_chasm::BusinessIdConflictPolicy::TerminateExisting,
        ] {
            racing_starts(false, policy, false, false).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_starts_re_evaluate_reuse_policy_for_closed_winner() {
        racing_starts(
            false,
            tokeira_chasm::BusinessIdConflictPolicy::UseExisting,
            false,
            true,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_superseding_starts_fence_the_observed_run() {
        racing_starts(
            false,
            tokeira_chasm::BusinessIdConflictPolicy::Fail,
            true,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn start_update_read_round_trip() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                Some("req-1".to_owned()),
                BusinessIdPolicy::default(),
            )
            .await
            .expect("start")
            .reference;

        let count = typed
            .read(&reference, |c, _ctx| Ok(c.data.counter))
            .await
            .expect("read");
        assert_eq!(count, 0);

        let (_r, outcome) = typed
            .update(&reference, |c, _ctx| {
                c.data.counter += 1;
                Ok(())
            })
            .await
            .expect("update");
        assert!(!outcome.closed);

        let count = typed
            .read(&reference, |c, _ctx| Ok(c.data.counter))
            .await
            .expect("read");
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn side_effect_task_is_dispatched_post_commit() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference;
        typed
            .update(&reference, |c, ctx| {
                c.data.counter += 1;
                ctx.add_task(TaskKind::SideEffect, 11, vec![], None)?;
                Ok(())
            })
            .await
            .unwrap();
        let dispatched = fx
            .dispatch
            .dispatched
            .lock()
            .expect("dispatched lock poisoned");
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].1.task.task_type_id, 11);
    }

    #[tokio::test]
    async fn pure_task_arms_single_timer() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference;
        typed
            .update(&reference, |c, ctx| {
                c.data.counter += 1;
                ctx.add_task(TaskKind::Pure, 20, vec![], Some(9_000))?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(fx.engine.armed_timer(&key()), Some(9_000));
    }

    #[tokio::test]
    async fn lifecycle_close_blocks_further_mutation() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference;
        let (_r, outcome) = typed
            .update(&reference, |c, _ctx| {
                c.data.done = true;
                Ok(())
            })
            .await
            .unwrap();
        assert!(outcome.closed);
        // A further mutating transition on a closed execution is rejected.
        let err = typed
            .update(&reference, |c, _ctx| {
                c.data.counter += 1;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ChasmError::ExecutionClosed));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_waits_until_the_execution_advances() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference;
        let start_vt = reference.execution_versioned_transition;

        // An update advances the clock; a poll since the start VT resolves at once.
        typed
            .update(&reference, |c, _ctx| {
                c.data.counter += 1;
                Ok(())
            })
            .await
            .unwrap();
        let outcome = fx
            .engine
            .poll_component(PollRequest {
                key: key(),
                since: start_vt,
            })
            .await
            .unwrap();
        assert_eq!(
            outcome.execution_vt.staleness_check(&start_vt),
            Staleness::Advanced
        );

        // Without a further commit only the caller ends the wait.
        let waiting = fx.engine.poll_component(PollRequest {
            key: key(),
            since: outcome.execution_vt,
        });
        let an_hour = std::time::Duration::from_secs(3600);
        assert!(tokio::time::timeout(an_hour, waiting).await.is_err());
    }

    #[tokio::test]
    async fn delete_removes_execution_and_visibility_is_recorded() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let reference = typed
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference;
        typed
            .update(&reference, |c, _ctx| {
                c.data.counter += 1;
                Ok(())
            })
            .await
            .unwrap();
        // The visibility hook recorded the contributing component's search attrs.
        assert!(
            !fx.visibility
                .recorded
                .lock()
                .expect("recorded lock poisoned")
                .is_empty()
        );

        fx.engine.delete_execution(&key()).await.unwrap();
        let err = fx.engine.read_component(&key()).await.unwrap_err();
        assert!(matches!(err, ChasmError::ExecutionNotFound));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_learns_at_once_that_its_execution_was_deleted() {
        let fx = fixture();
        let since = TypedEngine::<Counter>::new(fx.engine.clone())
            .start(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap()
            .reference
            .execution_versioned_transition;
        let poll = || fx.engine.poll_component(PollRequest { key: key(), since });
        // The poll waits before the delete begins.
        let target = key();
        let began = tokio::time::Instant::now();
        let (waiting, deleted) = tokio::join!(poll(), fx.engine.delete_execution(&target));
        deleted.unwrap();
        assert!(matches!(waiting, Err(ChasmError::ExecutionNotFound)));
        assert!(matches!(poll().await, Err(ChasmError::ExecutionNotFound)));
        assert_eq!(began.elapsed(), std::time::Duration::ZERO);
    }

    #[tokio::test]
    async fn reference_resolves_the_current_run_from_the_pointer() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        assert_eq!(typed.reference("ns", "counter-1").await.unwrap(), None);

        let started = typed
            .start(
                key(),
                CounterData::default(),
                Some("req-1".to_owned()),
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            typed.reference("ns", "counter-1").await.unwrap(),
            Some(started.reference.clone())
        );

        // A later commit moves the resolved reference with the execution clock, so
        // the one minted at start reads as stale against it.
        let (_, updated) = typed
            .update(&started.reference, |c, _ctx| {
                c.data.counter += 1;
                Ok(())
            })
            .await
            .unwrap();
        let resolved = typed
            .reference("ns", "counter-1")
            .await
            .unwrap()
            .expect("current run");
        assert_eq!(resolved, updated.reference);
        assert!(
            started
                .reference
                .is_stale(&resolved.execution_versioned_transition)
        );

        // Another id, or the same id under another archetype, resolves nothing.
        assert_eq!(typed.reference("ns", "counter-2").await.unwrap(), None);
        assert_eq!(
            fx.engine
                .current_reference("ns", 999, "counter-1")
                .await
                .unwrap(),
            None
        );

        fx.engine.delete_execution(&key()).await.unwrap();
        assert_eq!(typed.reference("ns", "counter-1").await.unwrap(), None);
    }

    #[tokio::test]
    async fn reference_follows_a_superseding_run() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let first = typed
            .start_with(
                key(),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
                |c, _ctx| {
                    c.data.done = true;
                    Ok(())
                },
            )
            .await
            .unwrap();
        assert_eq!(
            typed.reference("ns", "counter-1").await.unwrap(),
            Some(first.reference)
        );

        // The closed run stays current until a new start supersedes it.
        let second = typed
            .start(
                ExecutionKey::new("ns", "counter-1", "run-2"),
                CounterData::default(),
                None,
                BusinessIdPolicy::default(),
            )
            .await
            .unwrap();
        assert!(second.created);
        let resolved = typed
            .reference("ns", "counter-1")
            .await
            .unwrap()
            .expect("superseding run");
        assert_eq!(resolved.execution_key.run_id, "run-2");
        assert_eq!(resolved, second.reference);
    }

    #[tokio::test]
    async fn update_with_start_creates_then_mutates() {
        let fx = fixture();
        let typed = TypedEngine::<Counter>::new(fx.engine.clone());
        let (_r, outcome) = typed
            .update_with_start(key(), CounterData::default(), None, |c, _ctx| {
                c.data.counter += 5;
                Ok(())
            })
            .await
            .expect("update_with_start");
        assert!(!outcome.closed);
        let count = typed
            .read(&outcome.reference, |c, _ctx| Ok(c.data.counter))
            .await
            .unwrap();
        assert_eq!(count, 5);
    }
}
