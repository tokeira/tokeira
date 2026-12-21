//! Local close notifications only prompt an authoritative chain read.
//! The executor watches one chain while starts wait. The tick can still
//! recover a missed notification, including a close on another node.

use std::{
    fmt,
    sync::{Arc, Mutex},
};

use dashmap::DashMap;
use tokeira_kernel::WorkflowState;
use tokeira_storage::RunRepository;
use tokeira_types::{NamespaceId, RunId};

use super::{
    ScheduleEntry, ScheduleKey, ScheduleStore, chain_root,
    dispatch::{Executor, Work},
};
use crate::TokeiraRuntime;

type Chain = (NamespaceId, RunId);
type Wake = Box<dyn FnOnce() + Send + Sync>;

/// All lanes share this index because a successor can run on another lane.
/// Only the schedule that started a chain can own its overlap slot.
#[derive(Clone, Default)]
pub(crate) struct ScheduleWatchers(Arc<DashMap<Chain, Wake>>);

impl fmt::Debug for ScheduleWatchers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScheduleWatchers").finish_non_exhaustive()
    }
}

impl ScheduleWatchers {
    /// Called only after a terminal commit. Never take a schedule lock or
    /// issue a read on the committing task.
    pub(crate) fn closed(&self, state: &WorkflowState) {
        if let Some((_, wake)) = self.0.remove(&(state.namespace_id, chain_root(state))) {
            wake();
        }
    }
}

#[derive(Debug)]
struct Subscription {
    watchers: ScheduleWatchers,
    chain: Chain,
    token: Arc<()>,
    ready: bool,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if !self.ready {
            self.watchers.0.remove(&self.chain);
        }
    }
}

#[derive(Default, Debug)]
pub(super) struct Watch(Mutex<Option<Subscription>>);

impl Watch {
    pub(super) fn clear(&self) {
        self.0.lock().expect("schedule watcher").take();
    }

    // The schedule guard serializes registration, wake delivery and
    // executor handoff. A fresh registration must be followed by a read
    // to cover a close between the overlap decision and subscription.
    pub(super) fn arm<R: RunRepository + 'static>(
        &self,
        store: &Arc<ScheduleStore>,
        runtime: &Arc<TokeiraRuntime<R>>,
        key: &ScheduleKey,
        current: &ScheduleEntry,
    ) -> bool {
        let mut slot = self.0.lock().expect("schedule watcher");
        let Some(first) = current
            .info
            .running_workflows
            .first()
            .filter(|_| !current.info.buffered_actions.is_empty())
        else {
            slot.take();
            return false;
        };
        let chain = (first.namespace_id, first.run_id);
        // A ready handoff means the lane has consumed the callback.
        // Even the same chain needs a fresh registration before the
        // owner's recheck if the chain was open or its read failed
        // (service/worker/scheduler/activities.go:216-228 and
        // service/worker/scheduler/workflow.go:1625-1639 @ v1.32.0).
        if slot
            .as_ref()
            .is_some_and(|watch| watch.chain == chain && !watch.ready)
        {
            return false;
        }
        slot.take();
        let watchers = runtime.schedule_watchers.clone();
        let weak_store = Arc::downgrade(store);
        let runtime = Arc::downgrade(runtime);
        let key = key.clone();
        let owner = Arc::downgrade(&current.info.search.executor);
        let token = Arc::new(());
        let delivery = Arc::clone(&token);
        watchers.0.insert(
            chain,
            Box::new(move || {
                if let (Some(store), Some(runtime), Some(owner)) =
                    (weak_store.upgrade(), runtime.upgrade(), owner.upgrade())
                {
                    if store.executor_stop.is_cancelled() {
                        return;
                    }
                    let tasks = store.executor_tasks.clone();
                    tasks.spawn(async move {
                        store.wake_waiter(&runtime, key, owner, delivery);
                    });
                }
            }),
        );
        *slot = Some(Subscription {
            watchers,
            chain,
            token,
            ready: false,
        });
        true
    }
}

impl ScheduleStore {
    fn wake_waiter<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        key: ScheduleKey,
        executor: Arc<Executor>,
        token: Arc<()>,
    ) {
        let Some(current) = self.schedules.get_mut(&key) else {
            return;
        };
        if !Arc::ptr_eq(&current.info.search.executor, &executor) {
            return;
        }
        let mut slot = executor.watcher.0.lock().expect("schedule watcher");
        // A delayed task can find the same executor watching the same
        // chain again. Only its own subscription has lost its callback.
        // Marking a replacement ready would also skip removal on drop.
        let Some(watch) = slot
            .as_mut()
            .filter(|watch| Arc::ptr_eq(&watch.token, &token))
        else {
            return;
        };
        // The lane removed this one-shot callback. Both an existing owner
        // and a newly launched one must replace it if the start still waits.
        watch.ready = true;
        if executor.busy() {
            return;
        }
        let done = executor.begin();
        drop(slot);
        drop(current);
        drop(self.launch(
            runtime,
            key,
            executor,
            done,
            Work::Signal,
            runtime.clock().now(),
        ));
    }

    /// Describe returns its snapshot while the original executor processes
    /// the refresh alongside other ready signals. A recreated schedule must
    /// never receive an earlier incarnation's signal
    /// (service/frontend/workflow_handler.go:4535-4550 and
    /// service/worker/scheduler/workflow.go:789-790,1031-1037 @ v1.32.0).
    pub fn request_refresh<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        snapshot: &ScheduleEntry,
    ) {
        let key = (snapshot.namespace_id, snapshot.schedule_id.clone());
        let Some(mut current) = self.schedules.get_mut(&key) else {
            return;
        };
        if !current.same_schedule(snapshot) {
            return;
        }
        current.info.refresh_requested = true;
        let executor = Arc::clone(&current.info.search.executor);
        if executor.busy() {
            return;
        }
        let done = executor.begin();
        drop(current);
        drop(self.launch(
            runtime,
            key,
            executor,
            done,
            Work::Signal,
            runtime.clock().now(),
        ));
    }
}
