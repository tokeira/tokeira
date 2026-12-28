//! Precise in-memory timers for SPECULATIVE workflow tasks.
//!
//! A speculative workflow task lives entirely in mutable state — no durable
//! `WorkflowTaskScheduled`/`Started` events, no persisted timer row — so its
//! schedule-to-start and start-to-close deadlines are enforced by
//! runtime-in-memory timers, mirroring v1.32.0's `memoryScheduledQueue`
//! (`service/history/queues/speculative_workflow_task_timeout_queue.go` +
//! `tasks.WorkflowTaskTimeoutTask{InMemory:true}` @ v1.32.0; spec speculative-wft
//! R.2). The [`crate::wft_timeout`] scanner also wakes at active tracked deadlines;
//! these per-task timers retain speculative-task replacement and cancellation
//! independently of its bounded per-shard scans.
//!
//! Each timer is a per-run `tokio` task that sleeps until the deadline and then
//! submits `Command::WorkflowTaskTimedOut` on the run's lane. The kernel fences
//! a stale firing (the task it targeted has since been completed or superseded),
//! so a late timer is harmless. Arming replaces any prior timer for the run
//! (stale-timer guard, the analogue of v1.32.0's
//! `CheckSpeculativeWorkflowTaskTimeoutTask` pointer identity); a completion,
//! failure, or conversion-to-normal disarms it.
//!
//! The set is volatile, and a shard's next owner starts with an empty one. It
//! needs no timer for a task that no worker has started: the task's updates went
//! with the last owner's memory, and the next command on the run drops the task
//! with them ([`tokeira_kernel::forget_lost_updates`]). When an update is sent
//! again first, the commit that admits it keeps the stored task and arms its
//! timer for the stored deadline. The start-to-close deadline of a started task
//! is watched by the [`crate::wft_timeout`] scanner, which the sweep tells of it.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use time::OffsetDateTime;
use tokeira_clock::Clock;
use tokeira_kernel::{Command, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType};
use tokeira_types::{LogicalTaskSeq, RunKey, ShardId};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::{lane::LaneHandle, scanner::pick_lane_for_run_key, wft_timeout::WftTimeoutKind};

/// A live speculative timer. Its task stops waiting when this is dropped: when a
/// timer for a superseding task replaces it, when it is disarmed, and when the
/// whole set goes with the last of its holders.
#[derive(Debug)]
struct SpeculativeTimer {
    shard_id: ShardId,
    _cancel: DropGuard,
}

/// Set of precise in-memory speculative-task timers, keyed by run (one
/// speculative task per run at a time). Cloning shares the underlying map and
/// lane handles.
#[derive(Clone, Debug)]
pub struct SpeculativeTimerSet {
    inner: Arc<Mutex<HashMap<RunKey, SpeculativeTimer>>>,
    /// Lane handles used to submit the timeout when a timer fires. Shares the
    /// runtime's `shared_lanes` slot, which is backfilled once the lanes are
    /// spawned (construction-order cycle), so it may be empty at construction
    /// and populated by the time any timer actually fires.
    ///
    /// Weak, because each lane keeps this set and ends only once nobody holds a
    /// handle to it.
    lanes: Weak<Mutex<Vec<LaneHandle>>>,
    lane_count: usize,
    /// The clock the speculative deadlines were stamped with.
    clock: Arc<dyn Clock>,
    shutdown: Option<crate::RuntimeShutdownHandle>,
}

impl SpeculativeTimerSet {
    pub fn new(
        lanes: Weak<Mutex<Vec<LaneHandle>>>,
        lane_count: usize,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            lanes,
            lane_count,
            clock,
            shutdown: None,
        }
    }

    /// Attach the stack owner so fixture shutdown also joins precise deadlines.
    pub(crate) fn with_owner(mut self, shutdown: crate::RuntimeShutdownHandle) -> Self {
        if shutdown.is_manual() {
            self.shutdown = Some(shutdown);
        }
        self
    }

    /// Arm (or re-arm) the precise timer for a run's speculative task, replacing
    /// any prior timer. The spawned task sleeps until `deadline` and then submits
    /// `WorkflowTaskTimedOut(kind)` on the run's lane; a deadline already in the
    /// past fires immediately. `started_event_id` is 0 for a schedule-to-start
    /// timer.
    pub fn arm(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        logical_seq: LogicalTaskSeq,
        started_event_id: i64,
        deadline: OffsetDateTime,
        kind: WftTimeoutKind,
    ) {
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let lanes = self.lanes.clone();
        let lane_count = self.lane_count;
        let clock = self.clock.clone();
        #[cfg(feature = "test-support")]
        let scheduled = self
            .shutdown
            .as_ref()
            .is_some_and(|owner| owner.is_scheduled());
        let task = async move {
            crate::scheduled_select::scheduled_select! { scheduled;
                _ = task_cancel.cancelled() => return,
                _ = crate::deadline::sleep_until(clock.as_ref(), deadline) => {}
            }
            let timeout_type = match kind {
                WftTimeoutKind::StartToClose => WorkflowTaskTimeoutType::StartToClose,
                WftTimeoutKind::ScheduleToStart => WorkflowTaskTimeoutType::ScheduleToStart,
            };
            let lane = {
                // Without a runtime there is no lane, and the deadline is the
                // next owner's.
                let Some(lanes) = lanes.upgrade() else {
                    return;
                };
                let lanes = lanes.lock().expect("lanes lock poisoned");
                if lanes.is_empty() {
                    return;
                }
                pick_lane_for_run_key(&lanes, lane_count, run_key).clone()
            };
            // The kernel fences a stale firing (seq/started/attempt mismatch), so
            // a lost race with the worker's completion is a no-op reject. The
            // fired entry stays in the map until the resulting commit's lane hook
            // disarms it (or a re-arm / handoff evicts it) — a spent timer is
            // inert. The M.1 timer-task metrics are emitted by the kernel's
            // timeout handler (which knows the namespace and whether the timeout
            // applied), routed out as a post-commit op — see
            // `DispatchOp::RecordSpeculativeTimeout`.
            let _ = lane
                .submit(
                    run_key,
                    Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                        logical_seq,
                        started_event_id,
                        timeout_type,
                        now: clock.now(),
                    }),
                )
                .await;
        };
        if let Some(shutdown) = &self.shutdown {
            let _timer = shutdown.spawn(task);
        } else {
            tokio::spawn(task);
        }
        let timer = SpeculativeTimer {
            shard_id,
            _cancel: cancel.drop_guard(),
        };
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .insert(run_key, timer);
    }

    /// Disarm the run's speculative timer, if any (completion / failure /
    /// conversion-to-normal / a non-speculative pending task).
    pub fn disarm(&self, run_key: RunKey) {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .remove(&run_key);
    }

    /// Drop every timer for a shard on handoff. The module's docs say what its
    /// next owner does.
    pub fn remove_all_for_shard(&self, shard_id: ShardId) {
        let mut map = self.inner.lock().expect("inner lock poisoned");
        map.retain(|_, timer| timer.shard_id != shard_id);
    }
}

#[cfg(test)]
mod tests {
    use tokeira_clock::system_clock;
    use tokio::runtime::Handle;

    use super::*;

    /// The deadline of a timer can be minutes away. A set that has gone leaves no
    /// task that waits for one.
    #[tokio::test(start_paused = true)]
    async fn the_timers_of_a_set_end_with_it() {
        let tasks = || Handle::current().metrics().num_alive_tasks();
        let set = SpeculativeTimerSet::new(Weak::new(), 1, system_clock());
        let deadline = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let kind = WftTimeoutKind::StartToClose;
        for run in 0..3 {
            set.arm(
                RunKey::new(),
                ShardId(run),
                LogicalTaskSeq(1),
                0,
                deadline,
                kind,
            );
        }
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tasks(), 3, "the timers wait");
        drop(set);
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tasks(), 0);
    }
}
