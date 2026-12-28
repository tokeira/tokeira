//! What 0.9.1 takes for a deadline that has passed.
//!
//! The rules are copied from `crates/tokeira-runtime/src/timeout.rs`,
//! `activity_timeout.rs`, `activity_delivery.rs` and `nexus.rs`, and
//! `deadline_after` from `crates/tokeira-kernel/src/kernel.rs`, all at `v0.9.1`.
//! Their entries keep the fields that the rules read. What an entry copies from
//! a run is in its `From`.

use time::{Duration, OffsetDateTime};

use super::{ActivityState, NexusTimeoutType, PendingNexusOperation, WorkflowState};

fn deadline_after(anchor: OffsetDateTime, duration: Duration) -> OffsetDateTime {
    anchor
        .checked_add(duration)
        .unwrap_or(time::PrimitiveDateTime::MAX.assume_utc())
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTimeoutEntry {
    pub workflow_execution_timeout: Option<Duration>,
    pub workflow_run_timeout: Option<Duration>,
    pub started_at: OffsetDateTime,
    pub workflow_start_delay: Option<Duration>,
    pub first_run_started_at: Option<OffsetDateTime>,
}

impl From<&WorkflowState> for WorkflowTimeoutEntry {
    fn from(state: &WorkflowState) -> Self {
        Self {
            workflow_execution_timeout: state.workflow_execution_timeout,
            workflow_run_timeout: state.workflow_run_timeout,
            started_at: state.started_at,
            workflow_start_delay: state.workflow_start_delay,
            first_run_started_at: state.first_run_started_at,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowTimeoutViolation {
    ExecutionTimeout,
    RunTimeout,
}

pub fn evaluate_workflow_timeout(
    entry: &WorkflowTimeoutEntry,
    now: OffsetDateTime,
) -> Option<WorkflowTimeoutViolation> {
    let execution_started_at = entry.first_run_started_at.unwrap_or(entry.started_at);
    if let Some(timeout) = entry.workflow_execution_timeout
        && (now > deadline_after(execution_started_at, timeout)
            || timeout.is_zero() && now >= execution_started_at)
    {
        return Some(WorkflowTimeoutViolation::ExecutionTimeout);
    }

    let run_started_at = deadline_after(
        entry.started_at,
        entry.workflow_start_delay.unwrap_or(Duration::ZERO),
    );
    if let Some(timeout) = entry.workflow_run_timeout
        && (now > deadline_after(run_started_at, timeout)
            || timeout.is_zero() && now >= run_started_at)
    {
        return Some(WorkflowTimeoutViolation::RunTimeout);
    }

    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutViolation {
    ScheduleToClose,
    ScheduleToStart,
    StartToClose,
    Heartbeat,
}

fn timeout_tick(at: OffsetDateTime) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(
        at.unix_timestamp_nanos().div_euclid(1_000_000) * 1_000_000,
    )
    .expect("millisecond floor remains within the timestamp range")
}

// The numbers of the wire's `TimeoutType`, which break a tie.
fn proto_timeout_type(violation: TimeoutViolation) -> i32 {
    match violation {
        TimeoutViolation::StartToClose => 1,
        TimeoutViolation::ScheduleToStart => 2,
        TimeoutViolation::ScheduleToClose => 3,
        TimeoutViolation::Heartbeat => 4,
    }
}

pub fn evaluate_activity_timeout_with_heartbeat(
    activity: &ActivityState,
    heartbeat_at: Option<OffsetDateTime>,
    now: OffsetDateTime,
) -> Option<TimeoutViolation> {
    if activity.pause_info.is_some() {
        return None;
    }
    let deadline = |anchor, timeout: Option<Duration>, kind| {
        timeout
            .filter(|timeout| *timeout > Duration::ZERO)
            .map(|timeout| (deadline_after(anchor, timeout), kind))
    };
    let close = deadline(
        activity.scheduled_at,
        activity.schedule_to_close_timeout,
        TimeoutViolation::ScheduleToClose,
    );
    let (start, execution, heartbeat) = match activity.started_at {
        Some(started) => (
            None,
            deadline(
                started,
                activity.start_to_close_timeout,
                TimeoutViolation::StartToClose,
            ),
            deadline(
                heartbeat_at.unwrap_or(started).max(started),
                activity.heartbeat_timeout,
                TimeoutViolation::Heartbeat,
            ),
        ),
        None => (
            deadline(
                activity
                    .current_attempt_scheduled_at
                    .unwrap_or(activity.scheduled_at),
                activity.schedule_to_start_timeout,
                TimeoutViolation::ScheduleToStart,
            ),
            None,
            None,
        ),
    };
    [close, start, execution, heartbeat]
        .into_iter()
        .flatten()
        .min_by_key(|(at, kind)| (*at, proto_timeout_type(*kind)))
        .filter(|(at, _)| timeout_tick(*at) <= timeout_tick(now))
        .map(|(_, kind)| kind)
}

/// Until when a node offers an activity that waits, or `None` where it offers it
/// no more: the part of `ActivityQueueOffer::from_state` that reads the limits.
pub fn activity_offer_expires_at(
    activity: &ActivityState,
    now: OffsetDateTime,
) -> Option<OffsetDateTime> {
    let dispatch_at = activity.current_attempt_scheduled_at?;
    let mut expires_at = deadline_after(now, time::Duration::seconds(5));
    for (anchor, timeout) in [
        (activity.scheduled_at, activity.schedule_to_close_timeout),
        (dispatch_at, activity.schedule_to_start_timeout),
    ] {
        if let Some(timeout) = timeout.filter(|timeout| !timeout.is_zero()) {
            expires_at = expires_at.min(deadline_after(anchor, timeout));
        }
    }
    if expires_at <= now || expires_at <= dispatch_at {
        return None;
    }
    Some(expires_at)
}

pub fn evaluate_nexus_timeout(
    op: &PendingNexusOperation,
    now: OffsetDateTime,
) -> Option<NexusTimeoutType> {
    let mut fired: Option<(OffsetDateTime, NexusTimeoutType)> = None;
    let mut consider = |deadline: OffsetDateTime, kind: NexusTimeoutType| {
        if now >= deadline {
            match fired {
                Some((existing, _)) if existing <= deadline => {}
                _ => fired = Some((deadline, kind)),
            }
        }
    };

    if let Some(timeout) = op.schedule_to_close_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(op.scheduled_at, timeout),
            NexusTimeoutType::ScheduleToClose,
        );
    }
    if !op.started
        && let Some(timeout) = op.schedule_to_start_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(op.scheduled_at, timeout),
            NexusTimeoutType::ScheduleToStart,
        );
    }
    if let Some(started_at) = op.started_at
        && let Some(timeout) = op.start_to_close_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(started_at, timeout),
            NexusTimeoutType::StartToClose,
        );
    }

    fired.map(|(_, kind)| kind)
}
