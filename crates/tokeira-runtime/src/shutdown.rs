//! Cancellation and join ownership for runtime-scoped background work.
//!
//! A cancellation token by itself is not a shutdown boundary: it says work
//! should stop but gives the embedding host no proof that spans and guards have
//! actually finished. [`RuntimeShutdownHandle`] pairs cancellation with a
//! [`TaskTracker`], allowing explicit shutdown to
//! establish a real happens-before boundary before the host flushes telemetry.

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Instant,
};

#[cfg(feature = "test-support")]
use std::collections::BTreeMap;
#[cfg(feature = "test-support")]
use tokeira_storage::test_hooks::{TaskIdentity, TaskKey, activity::TaskActivity, current_task};
use tokio::task::JoinHandle;
use tokio_util::{either::Either, sync::CancellationToken, task::TaskTracker};

/// Cloneable cancellation and join boundary for runtime-owned tasks.
#[derive(Clone, Debug)]
pub struct RuntimeShutdownHandle {
    inner: Arc<RuntimeShutdownInner>,
}

#[derive(Debug)]
struct RuntimeShutdownInner {
    cancel: CancellationToken,
    tracker: TaskTracker,
    /// The tasks of the group that this one is a part of. See [`RuntimeShutdownHandle::part`].
    whole: Option<TaskTracker>,
    component_cancellations: Mutex<Vec<CancellationToken>>,
    #[cfg(feature = "test-support")]
    manual: bool,
    #[cfg(feature = "test-support")]
    aborts: Mutex<Vec<tokio::task::AbortHandle>>,
    #[cfg(feature = "test-support")]
    task_root: Option<TaskIdentity>,
    #[cfg(feature = "test-support")]
    external_parents: Mutex<BTreeMap<TaskKey, TaskIdentity>>,
    #[cfg(feature = "test-support")]
    activity: Mutex<Option<TaskActivity>>,
}

impl RuntimeShutdownHandle {
    /// Create an open tracker that accepts startup tasks until shutdown begins.
    pub fn new() -> Self {
        Self::with(CancellationToken::new(), None)
    }

    /// A part of this group, which can end before the rest of it.
    ///
    /// Its tasks belong to both. The end of the whole group ends them too, and waits for
    /// them. [`Self::begin_shutdown`] and [`Self::wait`] of the part concern it alone. A
    /// part has no parts of its own.
    ///
    /// The tasks of a group that a fixture drives by hand all end together, so there this
    /// is the group itself.
    pub fn part(&self) -> Self {
        if self.is_manual() {
            return self.clone();
        }
        debug_assert!(
            self.inner.whole.is_none(),
            "the whole group doesn't know the tasks of a part's part"
        );
        let whole = self.inner.tracker.clone();
        Self::with(self.inner.cancel.child_token(), Some(whole))
    }

    fn with(cancel: CancellationToken, whole: Option<TaskTracker>) -> Self {
        Self {
            inner: Arc::new(RuntimeShutdownInner {
                cancel,
                tracker: TaskTracker::new(),
                whole,
                component_cancellations: Mutex::new(Vec::new()),
                #[cfg(feature = "test-support")]
                manual: false,
                #[cfg(feature = "test-support")]
                aborts: Mutex::new(Vec::new()),
                #[cfg(feature = "test-support")]
                task_root: None,
                #[cfg(feature = "test-support")]
                external_parents: Mutex::new(BTreeMap::new()),
                #[cfg(feature = "test-support")]
                activity: Mutex::new(None),
            }),
        }
    }

    /// Construct an abortable owner for a stack driven explicitly by a fixture.
    /// Production uses cooperative shutdown so committed effects can finish.
    #[cfg(feature = "test-support")]
    pub fn manual() -> Self {
        let mut handle = Self::new();
        let inner = Arc::get_mut(&mut handle.inner).expect("new owner has no clones");
        inner.manual = true;
        inner.task_root = Some(TaskIdentity::new(TaskKey::root("stack")));
        handle
    }

    /// Attach poll/wake accounting before constructing any manual components.
    #[cfg(feature = "test-support")]
    pub(crate) fn set_activity(&self, activity: Option<TaskActivity>) {
        assert!(self.inner.manual, "task accounting requires a manual owner");
        *self.inner.activity.lock().expect("activity lock poisoned") = activity;
    }

    /// Whether this owner participates in explicit store-boundary scheduling.
    /// Manual stacks without accounting retain production branch selection.
    #[cfg(feature = "test-support")]
    pub fn is_scheduled(&self) -> bool {
        self.inner
            .activity
            .lock()
            .expect("activity lock poisoned")
            .is_some()
    }

    #[cfg(feature = "test-support")]
    fn with_activity<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        let activity = self
            .inner
            .activity
            .lock()
            .expect("activity lock poisoned")
            .clone();
        // Construct the registration before spawn, so even an unpolled child
        // prevents the scheduler from declaring the stack quiescent.
        let tracked = match activity {
            Some(activity) => Ok(activity.track(future)),
            None => Err(future),
        };
        async move {
            match tracked {
                Ok(future) => future.await,
                Err(future) => future.await,
            }
        }
    }

    /// Scope a fixture-owned call under an explicit logical key. This does not
    /// change cancellation ownership or spawn an extra executor task.
    #[cfg(feature = "test-support")]
    pub async fn scope_task<F: Future>(&self, key: TaskKey, future: F) -> F::Output {
        assert!(
            self.inner.manual,
            "explicit task keys require manual construction"
        );
        self.inner
            .task_root
            .as_ref()
            .expect("manual owner has a task root")
            .with_key(key)
            .scope(future)
            .await
    }

    #[cfg(feature = "test-support")]
    fn child_identity<F>(&self) -> TaskIdentity {
        let root = self
            .inner
            .task_root
            .as_ref()
            .expect("manual owner has a task root");
        let parent = match current_task() {
            Some(parent) if parent.shares_tree(root) => parent,
            Some(parent) => {
                // A caller may drive two stacks from the same scoped future.
                // Keep that caller's key, but allocate children independently
                // in each owner so one fixture cannot rename another's tasks.
                self.inner
                    .external_parents
                    .lock()
                    .expect("task identity lock poisoned")
                    .entry(parent.key().clone())
                    .or_insert_with(|| root.with_key(parent.key().clone()))
                    .clone()
            }
            None => root.clone(),
        };
        // The future's defining function supplies a stable label without
        // executor IDs or a process-wide spawn counter. Allocation happens in
        // the parent before the child can be polled.
        parent.child(std::any::type_name::<F>())
    }

    /// Whether periodic drivers are disabled for this stack.
    pub(crate) fn is_manual(&self) -> bool {
        #[cfg(feature = "test-support")]
        {
            self.inner.manual
        }
        #[cfg(not(feature = "test-support"))]
        {
            false
        }
    }

    /// Keep child work in the join boundary even when a parent JoinSet unwinds.
    pub(crate) fn tracked<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        let tracked = self.inner.tracker.track_future(future);
        match &self.inner.whole {
            Some(whole) => Either::Left(whole.track_future(tracked)),
            None => Either::Right(tracked),
        }
    }

    /// Carry identity into a child retained by an existing component JoinSet.
    /// Its cancellation and join ownership stay with that component; production
    /// receives the original future without an extra await or allocation.
    pub(crate) fn scope_child<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = F::Output> + use<F> {
        #[cfg(feature = "test-support")]
        {
            let identity = self.inner.manual.then(|| self.child_identity::<F>());
            self.with_activity(async move {
                match identity {
                    Some(identity) => identity.scope(future).await,
                    None => future.await,
                }
            })
        }
        #[cfg(not(feature = "test-support"))]
        future
    }

    /// Master cancellation token for loops owned directly by the caller.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.cancel.clone()
    }

    /// Spawn one task whose completion is owned by this shutdown boundary.
    #[must_use]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        #[cfg(feature = "test-support")]
        if self.inner.manual {
            let identity = self.child_identity::<F>();
            // Registration and cancellation share a lock: a concurrent spawn
            // cannot miss shutdown's abort snapshot and outlive the owner.
            let mut aborts = self
                .inner
                .aborts
                .lock()
                .expect("task registry lock poisoned");
            let owner = self.clone();
            let task = self.inner.tracker.spawn(self.with_activity(async move {
                let _panic = CancelOnPanic(owner);
                identity.scope(future).await
            }));
            aborts.retain(|task| !task.is_finished());
            aborts.push(task.abort_handle());
            if self.inner.cancel.is_cancelled() {
                task.abort();
            }
            return task;
        }
        tokio::spawn(self.tracked(future))
    }

    /// Run work that a call or a commit leaves behind, and that may be dropped
    /// at any point, once the runtime ends. The end of the runtime then waits
    /// only until it is gone.
    ///
    /// Not for a write to the store. One that nobody waits for can still commit,
    /// and by then the next owner may have the shard.
    pub(crate) fn spawn_until_shutdown<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let stopping = self.cancellation_token();
        drop(self.spawn(async move {
            stopping.run_until_cancelled(future).await;
        }));
    }

    /// Register a child whose result is consumed by a stateful pass.
    pub(crate) fn spawn_in<F, T>(
        &self,
        tasks: &mut tokio::task::JoinSet<T>,
        future: F,
    ) -> tokio::task::AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        #[cfg(feature = "test-support")]
        if self.inner.manual {
            let identity = self.child_identity::<F>();
            let mut aborts = self
                .inner
                .aborts
                .lock()
                .expect("task registry lock poisoned");
            let owner = self.clone();
            let task = tasks.spawn(self.tracked(self.with_activity(async move {
                let _panic = CancelOnPanic(owner);
                identity.scope(future).await
            })));
            aborts.retain(|task| !task.is_finished());
            if self.inner.cancel.is_cancelled() {
                task.abort();
            }
            aborts.push(task.clone());
            return task;
        }
        tasks.spawn(self.tracked(future))
    }

    /// Adopt a task that an existing component constructor already spawned.
    ///
    /// The wrapper keeps the component join handle inside the tracker, so the
    /// shutdown boundary does not report completion merely because the caller
    /// dropped its original handle.
    #[must_use]
    pub fn track_join<T>(
        &self,
        task: JoinHandle<T>,
    ) -> JoinHandle<Result<T, tokio::task::JoinError>>
    where
        T: Send + 'static,
    {
        #[cfg(feature = "test-support")]
        if self.inner.manual {
            let mut aborts = self
                .inner
                .aborts
                .lock()
                .expect("task registry lock poisoned");
            let abort = task.abort_handle();
            if self.inner.cancel.is_cancelled() {
                abort.abort();
            }
            aborts.retain(|task| !task.is_finished());
            aborts.push(abort);
            let owner = self.clone();
            // The join witness itself must survive cancellation; aborting it
            // would detach the adopted child before its guards have been dropped.
            return self.inner.tracker.spawn(async move {
                let result = task.await;
                if result.as_ref().is_err_and(|error| error.is_panic()) {
                    owner.begin_shutdown();
                }
                result
            });
        }
        self.spawn(task)
    }

    /// Register a pre-existing component token for synchronous cancellation.
    pub(crate) fn register_cancellation(&self, token: CancellationToken) {
        self.inner
            .component_cancellations
            .lock()
            .expect("runtime cancellation registry poisoned")
            .push(token);
    }

    /// Close task registration after startup without cancelling existing work.
    pub fn close_registration(&self) {
        self.inner.tracker.close();
    }

    /// Synchronously stop accepting tracked work and cancel every registered loop.
    pub fn begin_shutdown(&self) {
        self.inner.tracker.close();
        self.inner.cancel.cancel();
        #[cfg(feature = "test-support")]
        if self.inner.manual {
            for task in self
                .inner
                .aborts
                .lock()
                .expect("task registry lock poisoned")
                .iter()
            {
                task.abort();
            }
        }
        let cancellations = self
            .inner
            .component_cancellations
            .lock()
            .expect("runtime cancellation registry poisoned");
        for cancellation in cancellations.iter() {
            cancellation.cancel();
        }
    }

    /// Await tracked completion within one caller-owned absolute deadline.
    pub async fn wait(&self, deadline: Instant) -> Result<(), RuntimeShutdownError> {
        let now = Instant::now();
        if now >= deadline {
            return Err(RuntimeShutdownError::DeadlineExceeded {
                remaining_tasks: self.inner.tracker.len(),
            });
        }
        tokio::time::timeout(
            deadline.saturating_duration_since(now),
            self.inner.tracker.wait(),
        )
        .await
        .map_err(|_| RuntimeShutdownError::DeadlineExceeded {
            remaining_tasks: self.inner.tracker.len(),
        })
    }

    /// Join an abortable fixture owner without advancing a deadline clock.
    #[cfg(feature = "test-support")]
    pub async fn join(&self) {
        self.inner.tracker.wait().await;
    }

    /// Number of tracked tasks that have not completed.
    pub fn remaining_tasks(&self) -> usize {
        self.inner.tracker.len()
    }
}

#[cfg(feature = "test-support")]
struct CancelOnPanic(RuntimeShutdownHandle);

#[cfg(feature = "test-support")]
impl Drop for CancelOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.begin_shutdown();
        }
    }
}

impl Default for RuntimeShutdownHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// Failure to join runtime-owned work within the host's shutdown budget.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum RuntimeShutdownError {
    /// Tracked work did not finish before the absolute deadline.
    #[error("timed out joining {remaining_tasks} runtime tasks")]
    DeadlineExceeded {
        /// Number of tasks still registered when the deadline elapsed.
        remaining_tasks: usize,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[tokio::test]
    async fn cancellation_then_wait_is_a_real_completion_boundary() {
        let shutdown = RuntimeShutdownHandle::new();
        let cancel = shutdown.cancellation_token();
        let finished = Arc::new(AtomicBool::new(false));
        let task_finished = Arc::clone(&finished);
        let _task = shutdown.spawn(async move {
            cancel.cancelled().await;
            task_finished.store(true, Ordering::Release);
        });

        shutdown.begin_shutdown();
        shutdown
            .wait(Instant::now() + std::time::Duration::from_secs(1))
            .await
            .expect("tracked task joins");
        assert!(finished.load(Ordering::Acquire));
        assert_eq!(shutdown.remaining_tasks(), 0);
    }

    #[tokio::test]
    async fn deadline_reports_unfinished_work_without_blocking() {
        let shutdown = RuntimeShutdownHandle::new();
        let (_sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let _task = shutdown.spawn(async move {
            let _ = receiver.await;
        });
        shutdown.begin_shutdown();
        assert_eq!(
            shutdown.wait(Instant::now()).await,
            Err(RuntimeShutdownError::DeadlineExceeded { remaining_tasks: 1 })
        );
    }

    #[tokio::test]
    async fn a_part_ends_before_the_rest_and_with_it() {
        let soon = || Instant::now() + std::time::Duration::from_secs(1);
        let until_cancelled = |group: &RuntimeShutdownHandle| {
            drop(group.spawn(group.cancellation_token().cancelled_owned()));
        };
        let whole = RuntimeShutdownHandle::new();
        let (first, second) = (whole.part(), whole.part());
        for group in [&whole, &first, &second] {
            until_cancelled(group);
        }
        assert_eq!(whole.remaining_tasks(), 3);

        first.begin_shutdown();
        first.wait(soon()).await.expect("the part ends by itself");
        assert_eq!(whole.remaining_tasks(), 2);
        assert!(!whole.cancellation_token().is_cancelled());
        assert!(!second.cancellation_token().is_cancelled());

        whole.begin_shutdown();
        whole.wait(soon()).await.expect("the other part ends too");
        assert_eq!(second.remaining_tasks(), 0);
    }
}

#[cfg(all(test, feature = "test-support"))]
mod manual_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokeira_storage::test_hooks::with_origin;

    #[tokio::test]
    async fn command_children_keep_keys_but_own_their_origin() {
        let owner = RuntimeShutdownHandle::manual();
        let submitter = TaskKey::root("caller");
        owner
            .scope_task(TaskKey::root("lane"), async {
                with_origin(Some(submitter.clone()), async {
                    let task = owner.spawn(async { current_task().unwrap() });
                    let child = task.await.unwrap();
                    assert_eq!(child.origin(), Some(child.key()));
                    assert_eq!(child.key().0[0].label, "lane");
                    assert_eq!(child.key().0[1].ordinal, 0);
                    assert_eq!(current_task().unwrap().origin(), Some(&submitter));
                })
                .await;
                with_origin(None, async {
                    let task = owner.spawn(async { current_task().unwrap() });
                    let child = task.await.unwrap();
                    assert_eq!(child.origin(), Some(child.key()));
                    assert_eq!(child.key().0[1].ordinal, 1);
                    assert_eq!(current_task().unwrap().origin(), None);
                })
                .await;
            })
            .await;
        owner.begin_shutdown();
        owner
            .wait(Instant::now() + std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn component_children_keep_join_ownership_and_repeat_keys() {
        async fn run() -> Vec<TaskKey> {
            let owner = RuntimeShutdownHandle::manual();
            owner
                .scope_task(TaskKey::root("pass"), async {
                    let mut children = tokio::task::JoinSet::new();
                    for _ in 0..2 {
                        children.spawn(owner.scope_child(async {
                            current_task().expect("child identity").key().clone()
                        }));
                    }
                    assert_eq!(owner.remaining_tasks(), 0);
                    let mut keys = vec![];
                    while let Some(key) = children.join_next().await {
                        keys.push(key.unwrap());
                    }
                    keys.sort();
                    keys
                })
                .await
        }
        let first = run().await;
        assert_eq!(first, run().await);
        assert_ne!(first[0], first[1]);
        assert!(first.iter().all(|key| key.0[0].label == "pass"));
    }

    struct Live(Arc<AtomicUsize>);
    impl Drop for Live {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancelled_owner_joins_adopted_and_nested_tasks_after_a_panic() {
        let owner = RuntimeShutdownHandle::manual();
        let alive = Arc::new(AtomicUsize::new(2));
        let guard = Live(alive.clone());
        let adopted = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let adopted = owner.track_join(adopted);
        let guard = Live(alive.clone());
        let mut children = tokio::task::JoinSet::new();
        owner.spawn_in(&mut children, async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        owner.spawn_in(&mut children, async {
            panic!("nested failure");
        });
        while children.join_next().await.is_some() {}
        owner.join().await;
        assert!(adopted.await.unwrap().unwrap_err().is_cancelled());
        assert_eq!(alive.load(Ordering::SeqCst), 0);
        assert_eq!(owner.remaining_tasks(), 0);
    }
}
