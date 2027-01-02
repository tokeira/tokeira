//! Exact runnable accounting for a manually driven stack.
//!
//! Registration precedes spawning, and a wake remains outstanding until a poll
//! consumes it. A task is active throughout its poll, including a self-wake.
//! The host's watchdog and clock sentinel must stay outside this boundary.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

/// Per-stack accounting, with no executor IDs or global registration.
#[derive(Clone, Debug, Default)]
pub struct TaskActivity(Arc<Mutex<Registry>>);

#[derive(Debug, Default)]
struct Registry {
    next: u64,
    generation: u64,
    tasks: BTreeMap<u64, Status>,
}

impl Registry {
    fn changed(&mut self) {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("activity generation exhausted");
    }
}

#[derive(Debug)]
struct Status {
    runnable: bool,
    polling: bool,
    executor: Option<Waker>,
}

impl TaskActivity {
    /// Whether every task is presently Pending without an outstanding wake,
    /// or finished. Deferred executor wakes require the controller to validate
    /// an unchanged generation after a driver turn as well.
    pub fn is_quiescent(&self) -> bool {
        self.quiescent_generation().is_some()
    }

    /// An idle snapshot's generation changes on every registration, actual poll,
    /// wake and removal. Validate it after draining executor deferred wakes and
    /// the time driver before treating the snapshot as quiescence.
    pub fn quiescent_generation(&self) -> Option<u64> {
        let registry = self.0.lock().expect("activity lock poisoned");
        registry
            .tasks
            .values()
            .all(|task| !task.runnable && !task.polling)
            .then_some(registry.generation)
    }

    /// Register synchronously, before handing the future to an executor. The
    /// registration is released on completion, cancellation, or unwinding.
    pub fn track<F: Future>(&self, future: F) -> Tracked<F> {
        let mut registry = self.0.lock().expect("activity lock poisoned");
        let id = registry.next;
        registry.next = id.checked_add(1).expect("activity counter exhausted");
        registry.changed();
        registry.tasks.insert(
            id,
            Status {
                runnable: true,
                polling: false,
                executor: None,
            },
        );
        Tracked {
            future: Box::pin(future),
            wake: Arc::new(TaskWake {
                activity: self.clone(),
                id,
            }),
        }
    }
}

#[derive(Debug)]
struct TaskWake {
    activity: TaskActivity,
    id: u64,
}

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let executor = {
            let mut registry = self.activity.0.lock().expect("activity lock poisoned");
            let Some(task) = registry.tasks.get_mut(&self.id) else {
                return;
            };
            task.runnable = true;
            let executor = task.executor.clone();
            registry.changed();
            executor
        };
        // Never call an executor waker under the registry lock: a nested tracked
        // future may forward this wake into its enclosing tracked future.
        if let Some(executor) = executor {
            executor.wake();
        }
    }
}

/// A future whose pending state distinguishes a real wait from a queued wake.
#[derive(Debug)]
pub struct Tracked<F> {
    future: Pin<Box<F>>,
    wake: Arc<TaskWake>,
}

impl<F: Future> Future for Tracked<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        {
            let mut registry = self.wake.activity.0.lock().expect("activity lock poisoned");
            let task = registry
                .tasks
                .get_mut(&self.wake.id)
                .expect("live registration");
            task.executor = Some(cx.waker().clone());
            // A watchdog may poll its wrapper spuriously. Do not turn that poll
            // into progress by polling a sleeping service future again.
            if !task.runnable {
                return Poll::Pending;
            }
            task.runnable = false;
            task.polling = true;
            registry.changed();
        }
        let waker = Waker::from(self.wake.clone());
        let result = self.future.as_mut().poll(&mut Context::from_waker(&waker));
        let mut registry = self.wake.activity.0.lock().expect("activity lock poisoned");
        registry.changed();
        if result.is_ready() {
            registry.tasks.remove(&self.wake.id);
        } else {
            registry
                .tasks
                .get_mut(&self.wake.id)
                .expect("live registration")
                .polling = false;
        }
        result
    }
}

impl<F> Drop for Tracked<F> {
    fn drop(&mut self) {
        let mut registry = self.wake.activity.0.lock().expect("activity lock poisoned");
        if registry.tasks.remove(&self.wake.id).is_some() {
            registry.changed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, poll_fn};

    #[test]
    fn a_waiting_task_becomes_runnable_on_wake_and_spurious_polls_do_no_work() {
        let activity = TaskActivity::default();
        let saved = Mutex::new(None);
        let polls = Mutex::new(0);
        let mut task = std::pin::pin!(activity.track(poll_fn(|cx| {
            *saved.lock().unwrap() = Some(cx.waker().clone());
            *polls.lock().unwrap() += 1;
            Poll::<()>::Pending
        })));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(activity.is_quiescent());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert_eq!(*polls.lock().unwrap(), 1);
        saved.lock().unwrap().as_ref().unwrap().wake_by_ref();
        assert!(!activity.is_quiescent());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert_eq!(*polls.lock().unwrap(), 2);
        assert!(activity.is_quiescent());
    }

    #[test]
    fn registration_wakes_completion_and_cancellation_are_accounted_exactly() {
        let activity = TaskActivity::default();
        let mut saved = None;
        let mut task = Box::pin(activity.track(poll_fn(|cx| {
            saved = Some(cx.waker().clone());
            Poll::<()>::Pending
        })));
        assert!(!activity.is_quiescent());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(activity.is_quiescent());
        drop(task);
        saved.as_ref().unwrap().wake_by_ref();
        assert!(activity.is_quiescent());

        let mut task = Box::pin(activity.track(poll_fn(|cx| {
            cx.waker().wake_by_ref();
            Poll::<()>::Pending
        })));
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(!activity.is_quiescent());
        drop(task);
        assert!(activity.is_quiescent());
        let unpolled = activity.track(pending::<()>());
        assert!(!activity.is_quiescent());
        drop(unpolled);
        assert!(activity.is_quiescent());
        assert!(
            std::pin::pin!(activity.track(async {}))
                .as_mut()
                .poll(&mut cx)
                .is_ready()
        );
        assert!(activity.is_quiescent());
    }
}
