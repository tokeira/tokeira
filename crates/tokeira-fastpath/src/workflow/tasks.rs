//! The tasks that a run holds, each with what identifies the thing it is for.
//!
//! They are stored in the run's root node, so their layouts are a stored form: a field or a
//! variant is only ever added at the end.

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{ChasmError, Task, TaskKind, task_type_id_for_fqn};
use tokeira_kernel::{
    ActivityResolution, ActivityState, DispatchOp, ParentClosePolicy, RetryState, Transition,
    deadline_after,
};
use tokeira_runtime::{TimeoutViolation, final_timeout_failure};
use tokeira_types::{NamespaceId, RunId, WorkflowId};

/// Implement [`Task`] for a type that is stored with postcard.
macro_rules! postcard_task {
    ($task:ty, $kind:expr, $fqn:literal, $fire_at:expr) => {
        impl Task for $task {
            const KIND: TaskKind = $kind;
            const FQN: &'static str = $fqn;

            fn encode(&self) -> Result<Vec<u8>, ChasmError> {
                postcard::to_allocvec(self)
                    .map_err(|e| ChasmError::Internal(format!("encode {}: {e}", Self::FQN)))
            }

            fn decode(bytes: &[u8]) -> Result<Self, ChasmError> {
                postcard::from_bytes(bytes)
                    .map_err(|e| ChasmError::Validation(format!("decode {}: {e}", Self::FQN)))
            }

            fn fire_at(&self) -> Option<i64> {
                let fire_at: fn(&Self) -> Option<i64> = $fire_at;
                fire_at(self)
            }
        }
    };
}
/// Hand a scheduled workflow task to matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskDispatch {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// The task queue it goes to.
    pub task_queue: String,
    /// The run's normal task queue, set only when `task_queue` is its sticky
    /// queue: where the task goes instead when no worker polls the sticky one.
    pub normal_task_queue: Option<String>,
    /// Set when the transition that scheduled this task applied a speculative
    /// task's timeout: `Some(true)` for start-to-close, `Some(false)` for
    /// schedule-to-start. The dispatch's executor counts the timeout's metrics
    /// once the transition has committed, as the normal engine's publisher
    /// counts `DispatchOp::RecordSpeculativeTimeout`. Either timeout schedules
    /// the next task (`executeWorkflowTaskTimeoutTask`,
    /// `timer_queue_active_task_executor.go:427-464` @ v1.32.0), so this
    /// dispatch is there to carry it; the timer itself is a pure task, whose
    /// commit nothing outside the engine observes.
    pub speculative_timeout: Option<bool>,
}
postcard_task!(
    WorkflowTaskDispatch,
    TaskKind::SideEffect,
    "fastpath.workflow_task_dispatch",
    |_| None
);

/// Which speculative timeout, if any, `transition` applied
/// ([`WorkflowTaskDispatch::speculative_timeout`]).
pub(super) fn speculative_timeout(transition: &Transition) -> Option<bool> {
    transition.dispatch_ops.iter().find_map(|op| match op {
        DispatchOp::RecordSpeculativeTimeout { start_to_close, .. } => Some(*start_to_close),
        _ => None,
    })
}

/// Hand a scheduled activity attempt to matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityDispatch {
    /// The activity.
    pub activity_id: String,
    /// The event that scheduled it. A later activity can have the same ID.
    pub scheduled_event_id: i64,
    /// The attempt.
    pub attempt: u32,
    /// The attempt's stamp.
    pub stamp: u64,
    /// The task queue it goes to.
    pub task_queue: String,
}
postcard_task!(
    ActivityDispatch,
    TaskKind::SideEffect,
    "fastpath.activity_dispatch",
    |_| None
);

/// Work outside this run that a kernel effect of this run calls for, on another
/// run or on a Nexus endpoint, carried out after the commit.
///
/// v1.32.0 carries each of these out as a transfer task (or, for Nexus, an
/// outbound invocation task) of the source run, asynchronously, retrying
/// transient failures, and records the outcome on the source with a second
/// transition (`transfer_queue_active_task_executor.go`,
/// `components/nexusoperations/executors.go` @ v1.32.0). The task names only
/// what identifies the work; the executor reads everything else from the
/// source's state and history, as the transfer task reads it from mutable state
/// and the initiated event. Variants are only ever appended: the payload is
/// postcard, which encodes a variant by its index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossRunEffect {
    /// Signal the workflow a `SignalExternalWorkflowExecutionInitiated` event
    /// names, then record `ExternalWorkflowExecutionSignaled` or
    /// `SignalExternalWorkflowExecutionFailed` on this run.
    SignalExternal {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Request cancellation of the workflow a
    /// `RequestCancelExternalWorkflowExecutionInitiated` event names, then record
    /// the outcome on this run.
    CancelExternal {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Start the child a `StartChildWorkflowExecutionInitiated` event asks for,
    /// then record `ChildWorkflowExecutionStarted` or
    /// `StartChildWorkflowExecutionFailed` on this run (v1.32.0's
    /// `processStartChildExecution`, `transfer_queue_active_task_executor.go:
    /// 817-1177` @ v1.32.0). Owed while the run is open and the child is
    /// neither started nor failed; a closed parent's unstarted child is never
    /// started (:864-916 there).
    StartChild {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Let a started child's first workflow task be scheduled. v1.32.0 creates
    /// it only once the parent has recorded `ChildWorkflowExecutionStarted`
    /// (`createFirstWorkflowTask`, :1437 there); the kernel holds the child
    /// behind a gate until then. It stays with this run until the child has
    /// ended, because the child shows whether it is done, and a change of its
    /// own would write this run's whole state again. After the close it is
    /// owed only for an `ABANDON` child, the one case v1.32.0 still releases
    /// for a closed parent.
    ReleaseChild {
        /// The child's initiated event.
        initiated_event_id: i64,
    },
    /// Report this closed child's outcome to its parent: the last run of a
    /// child's chain owes it (`processCloseExecution`, :374-509 there).
    ChildResult,
    /// Apply a child's parent close policy once this run closed
    /// (`processParentClosePolicy`, :1854-1926 there).
    ///
    /// This run can close while the start of a child is on its way. v1.32.0
    /// doesn't have that case: it holds the parent's lock until the start is
    /// recorded. Here the close treats such a child as if its start had been
    /// recorded just before. If there turns out to be no child, nothing is owed.
    ParentClose {
        /// The child's namespace.
        namespace_id: NamespaceId,
        /// The child's workflow id.
        child_workflow_id: WorkflowId,
        /// The child's first run: the policy applies to whichever run of its
        /// chain is current.
        child_run_id: RunId,
        /// What to do. `ABANDON` is only owed to a child whose start was on its
        /// way: its first workflow task still has to be let go.
        policy: ParentClosePolicy,
    },
    /// Call attempt `attempt` of the Nexus operation scheduled at
    /// `scheduled_event_id` and record its outcome (`executeInvocationTask`,
    /// `components/nexusoperations/executors.go:162` @ v1.32.0). Owed while the
    /// operation is unstarted, not backing off, and at that attempt, the same
    /// fence v1.32.0's `InvocationTask.Validate` applies (`tasks.go:98` there),
    /// and until too many of its answers couldn't be written to history.
    NexusStart {
        /// The operation's scheduled event.
        scheduled_event_id: i64,
        /// The attempt this call is (the kernel's count of earlier attempts).
        attempt: u32,
    },
    /// Deliver attempt `attempt` of the cancellation requested at
    /// `requested_event_id` to the started Nexus operation scheduled at
    /// `scheduled_event_id` (`executeCancelationTask`, there). Owed while that
    /// cancellation is scheduled and at that attempt, and as long as its answers
    /// can be written.
    NexusCancel {
        /// The operation's scheduled event.
        scheduled_event_id: i64,
        /// The cancel request's event.
        requested_event_id: i64,
        /// The attempt this delivery is.
        attempt: u32,
    },
    /// Tell the closed run's completion callbacks how it ended. Owed by a closed
    /// run until each of them has taken that or refused it for good, which is
    /// recorded beside the run (`callback.rs`).
    DeliverCallbacks,
}
postcard_task!(
    CrossRunEffect,
    TaskKind::SideEffect,
    "fastpath.cross_run",
    |_| None
);

impl ActivityDispatch {
    pub(super) fn of(activity: &ActivityState) -> Self {
        Self {
            activity_id: activity.activity_id.clone(),
            scheduled_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            stamp: activity.stamp,
            task_queue: activity.task_queue.0.clone(),
        }
    }
}

/// A user timer's deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerFire {
    /// The timer.
    pub timer_id: String,
    /// The event that started it.
    pub started_event_id: i64,
    /// When it fires.
    pub fire_at_nanos: i64,
}
postcard_task!(TimerFire, TaskKind::Pure, "fastpath.timer_fire", |t| Some(
    t.fire_at_nanos
));

/// A retried activity attempt becoming dispatchable after its backoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRetryDue {
    /// The activity.
    pub activity_id: String,
    /// The event that scheduled it.
    pub scheduled_event_id: i64,
    /// The new attempt.
    pub attempt: u32,
    /// The new attempt's stamp.
    pub stamp: u64,
    /// When it becomes dispatchable.
    pub fire_at_nanos: i64,
}
postcard_task!(
    ActivityRetryDue,
    TaskKind::Pure,
    "fastpath.activity_retry_due",
    |t| Some(t.fire_at_nanos)
);

/// A started workflow task's start-to-close deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskTimeout {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// Its started event.
    pub started_event_id: i64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    WorkflowTaskTimeout,
    TaskKind::Pure,
    "fastpath.workflow_task_timeout",
    |t| Some(t.fire_at_nanos)
);

/// An unstarted workflow task's schedule-to-start deadline: a speculative task's
/// five seconds on the normal queue, or a sticky task's window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskScheduleTimeout {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    WorkflowTaskScheduleTimeout,
    TaskKind::Pure,
    "fastpath.workflow_task_schedule_timeout",
    |t| Some(t.fire_at_nanos)
);

/// A run's execution or run timeout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTimeout {
    /// The execution timeout, else the run timeout.
    pub execution: bool,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    RunTimeout,
    TaskKind::Pure,
    "fastpath.run_timeout",
    |t| Some(t.fire_at_nanos)
);

/// Which activity timeout a deadline is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeoutKind {
    /// Start-to-close: one attempt ran too long.
    StartToClose,
    /// Schedule-to-start: one attempt waited too long for a worker.
    ScheduleToStart,
    /// Schedule-to-close: the whole activity, across attempts, ran too long.
    ScheduleToClose,
    /// Heartbeat: a started attempt went too long without a heartbeat.
    Heartbeat,
}

impl TimeoutKind {
    /// The proto `TimeoutType` value.
    pub(super) fn proto(self) -> i32 {
        match self {
            Self::StartToClose => 1,
            Self::ScheduleToStart => 2,
            Self::ScheduleToClose => 3,
            Self::Heartbeat => 4,
        }
    }

    /// The name that the kernel's `ActivityTaskTimedOut` event keeps, which the
    /// edge reads back as the wire's `TimeoutType`. The normal engine writes
    /// `start_to_close` and so on; the edge reads both spellings.
    fn event_name(self) -> &'static str {
        match self {
            Self::StartToClose => "StartToClose",
            Self::ScheduleToStart => "ScheduleToStart",
            Self::ScheduleToClose => "ScheduleToClose",
            Self::Heartbeat => "Heartbeat",
        }
    }

    /// The same timeout under the normal engine's name, whose failures an
    /// attempt that timed out here keeps too.
    pub(super) fn violation(self) -> TimeoutViolation {
        match self {
            Self::StartToClose => TimeoutViolation::StartToClose,
            Self::ScheduleToStart => TimeoutViolation::ScheduleToStart,
            Self::ScheduleToClose => TimeoutViolation::ScheduleToClose,
            Self::Heartbeat => TimeoutViolation::Heartbeat,
        }
    }

    /// What resolves an activity whose attempt timed out when retries are over
    /// (`processSingleActivityTimeoutTask`,
    /// `timer_queue_active_task_executor.go:312-350 @ v1.32.0`). When the retry
    /// state is TIMEOUT there was no time for another attempt, and the timeout
    /// becomes a ScheduleToClose one, except for a ScheduleToStart timeout,
    /// which is never retried and stays what it is.
    pub(super) fn terminal(
        self,
        retry_state: RetryState,
        activity: &ActivityState,
    ) -> ActivityResolution {
        let converted = retry_state == RetryState::Timeout && self != Self::ScheduleToStart;
        let recorded = if converted {
            Self::ScheduleToClose
        } else {
            self
        };
        ActivityResolution::TimedOut {
            timeout_type: recorded.event_name().to_owned(),
            retry_state,
            failure: Some(final_timeout_failure(
                self.violation(),
                converted,
                activity.heartbeat_details.as_ref(),
                activity.last_failure.as_ref(),
            )),
        }
    }
}

/// When a started attempt's heartbeat deadline falls, if it has a heartbeat
/// timeout: its heartbeat timeout after the later of its start and its latest
/// heartbeat. A heartbeat kept from an earlier attempt cannot move the deadline
/// before this attempt's start (`evaluate_activity_timeout`, `tokeira-runtime`
/// `activity_timeout.rs`; `timer_sequence.go:406-450 @ v1.32.0`).
pub(super) fn heartbeat_deadline(activity: &ActivityState) -> Option<OffsetDateTime> {
    let started = activity.started_at?;
    let timeout = activity
        .heartbeat_timeout
        .filter(|timeout| *timeout > Duration::ZERO)?;
    let anchor = activity.last_heartbeat_at.unwrap_or(started).max(started);
    Some(deadline_after(anchor, timeout))
}

/// An activity's timeout deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityTimeout {
    /// The activity.
    pub activity_id: String,
    /// The event that scheduled it.
    pub scheduled_event_id: i64,
    /// The attempt it was set for (schedule-to-close spans attempts).
    pub attempt: u32,
    /// That attempt's stamp.
    pub stamp: u64,
    /// Which timeout.
    pub kind: TimeoutKind,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    ActivityTimeout,
    TaskKind::Pure,
    "fastpath.activity_timeout",
    |t| Some(t.fire_at_nanos)
);

/// A pending Nexus operation's next deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusTimeout {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusTimeout,
    TaskKind::Pure,
    "fastpath.nexus_timeout",
    |t| { Some(t.fire_at_nanos) }
);

/// The end of a Nexus call's backoff: the operation's next attempt is due.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusRetryDue {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The attempt count the backoff followed.
    pub attempt: u32,
    /// When the next attempt is due.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusRetryDue,
    TaskKind::Pure,
    "fastpath.nexus_retry_due",
    |t| { Some(t.fire_at_nanos) }
);

/// The end of a Nexus cancellation's backoff: its next delivery is due.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusCancelRetryDue {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The cancel request's event.
    pub requested_event_id: i64,
    /// The attempt count the backoff followed.
    pub attempt: u32,
    /// When the next delivery is due.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusCancelRetryDue,
    TaskKind::Pure,
    "fastpath.nexus_cancel_retry_due",
    |t| Some(t.fire_at_nanos)
);

/// The task type id the engine's dispatch sink sees for a workflow task dispatch.
pub fn workflow_task_dispatch_type() -> u32 {
    task_type_id_for_fqn(WorkflowTaskDispatch::FQN)
}

/// The task type id for an activity dispatch.
pub fn activity_dispatch_type() -> u32 {
    task_type_id_for_fqn(ActivityDispatch::FQN)
}

/// The task type id for a cross-run effect.
pub fn cross_run_type() -> u32 {
    task_type_id_for_fqn(CrossRunEffect::FQN)
}
