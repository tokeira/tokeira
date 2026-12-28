//! The work rows that 0.9.1 derives from a run's state, from
//! `workflow_dispatch.rs`, `activity_dispatch.rs`, `outbound.rs` and
//! `dispatch_key.rs` of `tokeira-storage`, and `merge_priority` from
//! `tokeira-kernel/src/state.rs`, at the tag.
//!
//! The row types are the current ones: their definitions are unchanged, except
//! that they now compare two weights that are not a number as equal, which 0.9.1
//! does not. The tests compare these rows with the current derivations.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{OperationIncarnation, OperationKey, OperationKind, state::Priority};
use tokeira_types::{QueueKey, RunKey, ShardId, TaskKind, dsql_spread_uuid};
use uuid::Uuid;

use super::{
    ExecutionStatus, NexusOperationCancellationState, OUTBOUND_STATE_VERSION, StickyAffinity,
    WorkflowState, WorkflowTaskType,
};
use crate::{
    ActivityDispatchDataError, ActivityDispatchRow, ActivityIncarnation, OperationRow,
    RecoveryError, WorkflowDispatchRouting, WorkflowDispatchRow, WorkflowTaskIncarnation,
};

pub fn derive_workflow_dispatch(
    state: &WorkflowState,
    execution_home: ShardId,
) -> Option<WorkflowDispatchRow> {
    let pending = state.pending_workflow_task.as_ref()?;
    if state.status != ExecutionStatus::Running
        || pending.started_event_id.is_some()
        || pending.task_type != WorkflowTaskType::Normal
    {
        return None;
    }
    let sticky = recoverable_sticky(state);
    let priority_key = state
        .priority
        .as_ref()
        .map_or(0, |priority| priority.priority_key);
    Some(WorkflowDispatchRow {
        incarnation: WorkflowTaskIncarnation {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
        },
        execution_home,
        namespace_id: state.namespace_id,
        queue_name: sticky.map_or_else(
            || state.task_queue.clone(),
            |affinity| affinity.sticky_queue.clone(),
        ),
        normal_queue_name: state.task_queue.clone(),
        sticky: sticky.is_some(),
        routing: state
            .deployment
            .as_ref()
            .map_or(WorkflowDispatchRouting::Live, |deployment| {
                WorkflowDispatchRouting::Exact {
                    deployment: deployment.clone(),
                    build_id: state.build_id.clone(),
                }
            }),
        scheduled_at: dispatch_timestamp(pending.scheduled_at),
        priority_key: if priority_key == 0 {
            3
        } else {
            priority_key.clamp(1, 5) as i16
        },
        priority: state.priority.clone(),
        sticky_worker: sticky.map(|affinity| affinity.worker_identity.clone()),
        schedule_to_start_deadline: pending.schedule_to_start_deadline.map(dispatch_timestamp),
    })
}

fn recoverable_sticky(state: &WorkflowState) -> Option<&StickyAffinity> {
    state
        .pending_workflow_task
        .as_ref()?
        .schedule_to_start_deadline?;
    state
        .sticky
        .as_ref()
        .filter(|affinity| !affinity.sticky_queue.0.is_empty())
}

pub fn derive_activity_dispatch(
    state: &WorkflowState,
    home: ShardId,
) -> Result<BTreeMap<Uuid, ActivityDispatchRow>, ActivityDispatchDataError> {
    let mut rows = BTreeMap::new();
    if state.status != ExecutionStatus::Running {
        return Ok(rows);
    }
    for (id, activity) in &state.activities {
        let invalid = |reason: &str| ActivityDispatchDataError {
            run_key: state.run_key,
            activity_id: id.clone(),
            reason: reason.into(),
        };
        if activity.started_at.is_some() != activity.started_event_id.is_some() {
            return Err(invalid("started timestamp and event markers disagree"));
        }
        if activity.started_at.is_some() || activity.pause_info.is_some() {
            continue;
        }
        if id != &activity.activity_id {
            return Err(invalid("activity map key disagrees with its identity"));
        }
        let scheduled = activity
            .current_attempt_scheduled_at
            .ok_or_else(|| invalid("unstarted activity has no current attempt schedule"))?;
        let row = ActivityDispatchRow {
            key: activity_dispatch_key(state.run_key, id),
            incarnation: ActivityIncarnation {
                run_key: state.run_key,
                activity_id: id.clone(),
                schedule_event_id: activity.schedule_event_id,
                attempt: activity.attempt,
                stamp: activity.stamp,
            },
            execution_home: home,
            queue: QueueKey {
                namespace_id: state.namespace_id,
                task_queue: activity.task_queue.clone(),
                task_kind: TaskKind::Activity,
                deployment: activity
                    .deployment
                    .clone()
                    .or_else(|| state.deployment.clone()),
                build_id: activity.build_id.clone().or_else(|| state.build_id.clone()),
            },
            queue_key: lookup_digest(b"queue", Some(&activity.task_queue.0)),
            priority: merge_priority(state.priority.as_ref(), activity.priority.as_ref()),
            dispatch_revision: state
                .versioning_info
                .as_ref()
                .map_or(0, |info| info.revision_number),
            dispatch_at: dispatch_timestamp(scheduled),
        };
        row.validate()?;
        if rows.insert(row.key, row).is_some() {
            return Err(invalid(
                "distinct activities collide on the durable slot key",
            ));
        }
    }
    Ok(rows)
}

fn activity_dispatch_key(run_key: RunKey, activity_id: &str) -> Uuid {
    dsql_spread_uuid(&[
        b"activity-dispatch",
        run_key.0.as_bytes(),
        activity_id.as_bytes(),
    ])
}

pub fn derive_operations(
    state: &WorkflowState,
    home: ShardId,
) -> Result<Vec<OperationRow>, RecoveryError> {
    let outbound = state
        .outbound
        .as_ref()
        .ok_or(RecoveryError::LegacyState(state.run_key))?;
    if outbound.version != OUTBOUND_STATE_VERSION {
        return Err(RecoveryError::UnsupportedVersion {
            run: state.run_key,
            version: outbound.version,
        });
    }
    let mut rows = Vec::new();
    let mut push = |kind, initiating_event, requested_event, attempt, due_at, target| {
        rows.push(OperationRow {
            incarnation: OperationIncarnation {
                key: OperationKey {
                    source_run: state.run_key,
                    kind,
                    initiating_event,
                },
                requested_event,
                attempt,
            },
            source_home: home,
            due_at,
            target,
        });
    };
    if state.is_open() {
        for child in state
            .children
            .values()
            .filter(|child| child.started_event_id.is_none())
        {
            push(
                OperationKind::ChildStart,
                child.initiated_event_id,
                0,
                0,
                state.started_at,
                Some((child.namespace_id, child.child_workflow_id.clone())),
            );
        }
        for signal in state.pending_external_signals.values() {
            push(
                OperationKind::ExternalSignal,
                signal.initiated_event_id,
                0,
                0,
                state.started_at,
                Some((
                    signal.target_namespace_id,
                    signal.target_workflow_id.clone(),
                )),
            );
        }
        for cancel in state.pending_external_cancels.values() {
            push(
                OperationKind::ExternalCancel,
                cancel.initiated_event_id,
                0,
                0,
                state.started_at,
                Some((
                    cancel.target_namespace_id,
                    cancel.target_workflow_id.clone(),
                )),
            );
        }
        for operation in state.pending_nexus_operations.values() {
            if !operation.started {
                push(
                    OperationKind::NexusStart,
                    operation.scheduled_event_id,
                    0,
                    operation.attempt,
                    operation.next_attempt_at.unwrap_or(operation.scheduled_at),
                    None,
                );
            }
            if let Some(cancel) = &operation.cancellation
                && matches!(
                    cancel.state,
                    NexusOperationCancellationState::Scheduled
                        | NexusOperationCancellationState::BackingOff
                )
            {
                push(
                    OperationKind::NexusCancel,
                    operation.scheduled_event_id,
                    cancel.requested_event_id,
                    cancel.attempt,
                    cancel
                        .next_attempt_at
                        .or(cancel.requested_time)
                        .unwrap_or(operation.scheduled_at),
                    None,
                );
            }
        }
    }
    if state.is_open() {
        for release in outbound.child_releases.values() {
            push(
                OperationKind::ChildRelease,
                release.initiating_event,
                0,
                0,
                state.started_at,
                Some((release.namespace_id, release.workflow_id.clone())),
            );
        }
    }
    rows.sort_by_key(|row| row.incarnation.key);
    if rows
        .windows(2)
        .any(|pair| pair[0].incarnation.key == pair[1].incarnation.key)
        || rows
            .iter()
            .any(|row| row.incarnation.key.initiating_event <= 0)
    {
        return Err(RecoveryError::InvalidIdentity {
            run: state.run_key,
            detail: "duplicate or non-positive initiating event",
        });
    }
    Ok(rows)
}

fn merge_priority(base: Option<&Priority>, override_: Option<&Priority>) -> Option<Priority> {
    if base.is_none() && override_.is_none() {
        return None;
    }
    let base = base.cloned().unwrap_or(Priority {
        priority_key: 0,
        fairness_key: String::new(),
        fairness_weight: 0.0,
    });
    let override_ = override_.cloned().unwrap_or(Priority {
        priority_key: 0,
        fairness_key: String::new(),
        fairness_weight: 0.0,
    });
    Some(Priority {
        priority_key: if override_.priority_key == 0 {
            base.priority_key
        } else {
            override_.priority_key
        },
        fairness_key: if override_.fairness_key.is_empty() {
            base.fairness_key
        } else {
            override_.fairness_key
        },
        fairness_weight: if override_.fairness_weight == 0.0 {
            base.fairness_weight
        } else {
            override_.fairness_weight
        },
    })
}

fn lookup_digest(domain: &[u8], value: Option<&str>) -> String {
    let mut digest = Sha256::new();
    digest.update(b"tokeira-workflow-dispatch-v1\0");
    digest.update((domain.len() as u64).to_be_bytes());
    digest.update(domain);
    digest.update([u8::from(value.is_some())]);
    if let Some(value) = value {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

fn dispatch_timestamp(value: OffsetDateTime) -> OffsetDateTime {
    let epoch = OffsetDateTime::UNIX_EPOCH + Duration::seconds(946_684_800);
    epoch
        + Duration::microseconds(
            i64::try_from((value - epoch).whole_microseconds())
                .expect("time's supported date range fits SQL timestamp microseconds"),
        )
}
