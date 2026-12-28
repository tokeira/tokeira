//! Completions derive from returned states, never a racy follow-up load.

use super::super::{AppliedRun, ReadVersion, StoreCompletion, StoreOutcome};
use crate::{
    CommitResult, DeleteRunResult, LeaseFenceLost, LeaseOutcome, NexusEndpointStoreError,
    PairCommitResult, PublicationResult, WorkflowRuleCreateResult, WorkflowRuleDeleteResult,
};
use tokeira_kernel::{LoadedRun, WorkflowState};
use tokeira_types::RunKey;

/// Describe an outcome with no authoritative run writes or injected failure.
pub fn completion(outcome: StoreOutcome) -> StoreCompletion {
    StoreCompletion {
        outcome,
        applied_runs: Vec::new(),
        run_images: Vec::new(),
        declared_runs: Vec::new(),
        participants_known: true,
        read_versions: Vec::new(),
        deduplicated: Vec::new(),
        fault: None,
        returned_error: None,
    }
}
/// Successful opaque operations cannot supply more specific effect receipts.
pub fn applied<T>(_: &T) -> StoreCompletion {
    completion(StoreOutcome::Applied)
}
pub(super) fn error(error: &anyhow::Error) -> StoreCompletion {
    if let Some(refused) = error.downcast_ref::<NexusEndpointStoreError>() {
        return match refused {
            NexusEndpointStoreError::VersionMismatch { .. } => completion(StoreOutcome::Conflict),
            NexusEndpointStoreError::DuplicateName(_) => completion(StoreOutcome::Duplicate),
            NexusEndpointStoreError::NotFound(_)
            | NexusEndpointStoreError::NameTooLong { .. }
            | NexusEndpointStoreError::MalformedPageToken => completion(StoreOutcome::Refused),
            NexusEndpointStoreError::Store(cause) => self::error(cause),
        };
    }
    let serialization = error
        .downcast_ref::<sqlx::Error>()
        .and_then(sqlx::Error::as_database_error)
        .is_some_and(|error| error.code().as_deref() == Some("40001"));
    completion(
        if serialization
            || error.is::<crate::WorkflowDispatchRepairConflict>()
            || error.is::<crate::ActivityDispatchRepairConflict>()
            || matches!(
                error.downcast_ref::<crate::WorkerTaskProvenanceError>(),
                Some(crate::WorkerTaskProvenanceError::DigestConflict)
            )
        {
            StoreOutcome::Conflict
        } else if error.is::<LeaseFenceLost>() {
            StoreOutcome::Refused
        } else {
            StoreOutcome::Error
        },
    )
}

pub(super) fn changed(value: &bool) -> StoreCompletion {
    completion(if *value {
        StoreOutcome::Applied
    } else {
        StoreOutcome::Duplicate
    })
}
pub(super) fn validated(value: &bool) -> StoreCompletion {
    completion(if *value {
        StoreOutcome::Applied
    } else {
        StoreOutcome::Refused
    })
}
fn run(state: &WorkflowState) -> AppliedRun {
    AppliedRun {
        run: state.run_key,
        transition_seq: state.transition_seq,
    }
}

fn image(state: &WorkflowState) -> super::super::RunImage {
    super::super::RunImage {
        applied: run(state),
        namespace: state.namespace_id,
        workflow: state.workflow_id.0.clone(),
        run_id: state.run_id,
        status: state.status,
        reset_run_id: state.reset_run_id,
        signal_count: state.signal_count,
        activity: Some(super::super::ActivityRunImage {
            pending: state
                .activities
                .iter()
                .map(|(id, activity)| {
                    (
                        id.clone(),
                        super::super::ActivityImage {
                            scheduled: activity.schedule_event_id,
                            started: activity.started_event_id,
                        },
                    )
                })
                .collect(),
            events: state.last_event_id
                + i64::try_from(state.buffered_events.len()).expect("buffered events fit i64"),
            workflow_task: state
                .pending_workflow_task
                .as_ref()
                .map(|task| task.scheduled_event_id),
        }),
    }
}
pub(super) fn commit(result: &CommitResult, noop: bool) -> StoreCompletion {
    match result {
        CommitResult::Applied { new_state } => {
            let mut value = completion(StoreOutcome::Applied);
            // A guarded no-op validates its read set but writes no new sequence
            // (dsql/run_repository/commit.rs:122–134).
            if !noop {
                value.applied_runs.push(run(new_state));
                value.run_images.push(image(new_state));
            }
            value
        }
        CommitResult::Conflict { .. } => completion(StoreOutcome::Conflict),
        CommitResult::Duplicate => completion(StoreOutcome::Duplicate),
        CommitResult::CurrentExecutionConflict { .. } => completion(StoreOutcome::Refused),
    }
}
pub(super) fn pair(result: &PairCommitResult) -> StoreCompletion {
    match result {
        PairCommitResult::Applied {
            closing_state,
            successor_state,
        } => {
            let mut value = completion(StoreOutcome::Applied);
            value.applied_runs = vec![run(closing_state), run(successor_state)];
            value.run_images = vec![image(closing_state), image(successor_state)];
            value
        }
        PairCommitResult::Conflict { .. } => completion(StoreOutcome::Conflict),
        PairCommitResult::Duplicate => completion(StoreOutcome::Duplicate),
        PairCommitResult::SizeRefused => completion(StoreOutcome::Refused),
    }
}
pub(super) fn publication(result: &PublicationResult) -> StoreCompletion {
    match result {
        PublicationResult::Applied {
            participants,
            new_run,
        } => {
            let mut value = completion(StoreOutcome::Applied);
            value.applied_runs = participants
                .iter()
                .chain(std::iter::once(new_run.as_ref()))
                .map(run)
                .collect();
            value.run_images = participants
                .iter()
                .chain(std::iter::once(new_run.as_ref()))
                .map(image)
                .collect();
            value
        }
        PublicationResult::AlreadyPublished { .. } => completion(StoreOutcome::Duplicate),
        PublicationResult::Conflict { .. } => completion(StoreOutcome::Conflict),
    }
}
pub(super) fn delete(result: &DeleteRunResult) -> StoreCompletion {
    match result {
        DeleteRunResult::Deleted { tombstone } => {
            let mut value = completion(StoreOutcome::Applied);
            value.applied_runs.push(AppliedRun {
                run: tombstone.run_key,
                transition_seq: tombstone.transition_seq,
            });
            value
        }
        DeleteRunResult::NotFound => completion(StoreOutcome::Refused),
        DeleteRunResult::Conflict { .. } => completion(StoreOutcome::Conflict),
    }
}
pub(super) fn lease(result: &LeaseOutcome) -> StoreCompletion {
    completion(match result {
        LeaseOutcome::Acquired { .. } | LeaseOutcome::Renewed { .. } => StoreOutcome::Applied,
        LeaseOutcome::Rejected { .. } => StoreOutcome::Refused,
    })
}
pub(super) fn create_rule(result: &WorkflowRuleCreateResult) -> StoreCompletion {
    completion(match result {
        WorkflowRuleCreateResult::Created => StoreOutcome::Applied,
        WorkflowRuleCreateResult::AlreadyExists => StoreOutcome::Duplicate,
        WorkflowRuleCreateResult::LimitExceeded => StoreOutcome::Refused,
    })
}
pub(super) fn delete_rule(result: &WorkflowRuleDeleteResult) -> StoreCompletion {
    completion(match result {
        WorkflowRuleDeleteResult::Deleted => StoreOutcome::Applied,
        WorkflowRuleDeleteResult::NotFound => StoreOutcome::Refused,
    })
}

/// A load receipt is the returned image, including retained outbound source state.
pub(super) fn loaded(result: &LoadedRun, run: RunKey) -> StoreCompletion {
    let mut completion = completion(StoreOutcome::Applied);
    if let LoadedRun::Existing(state) = result {
        completion.run_images.push(image(state));
    }
    completion.read_versions.push(ReadVersion {
        run,
        transition_seq: match result {
            LoadedRun::Existing(state) => Some(state.transition_seq),
            LoadedRun::Absent => None,
        },
    });
    completion
}

pub(super) fn dedupe(result: &Option<crate::RequestRecord>) -> StoreCompletion {
    let mut completion = completion(StoreOutcome::Applied);
    if let Some(record) = result {
        completion.deduplicated.push(super::super::DedupeReceipt {
            request: record.request_id.0.clone(),
            applied: AppliedRun {
                run: record.run_key,
                transition_seq: record.first_seen_transition_seq,
            },
        });
    }
    completion
}

pub(super) fn projection_page(page: &crate::ProjectionPage) -> StoreCompletion {
    let mut completion = completion(StoreOutcome::Applied);
    completion.read_versions = page
        .images
        .iter()
        .map(|image| ReadVersion {
            run: image.run_key,
            transition_seq: Some(image.transition_seq),
        })
        .collect();
    completion
}
