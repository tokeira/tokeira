//! Public transactions derived from Temporal server v1.31.0.
//!
//! Roles describe public changes, not storage participants. A closed current run
//! distinct from reset's base participates in persistence without a public change
//! (`service/history/ndc/workflow_resetter.go:391-428 @ v1.31.0`). An implementation
//! may split persistence only when the resulting history still admits one point
//! for all these changes. Refusal before that point changes nothing; an unknown
//! transaction outcome admits all or none, never a proper subset.
//! Completion by ID can fabricate an activity start; that start, completion and
//! any required workflow task belong to one update, even for an explicit old run.

use serde::{Deserialize, Serialize};
use tokeira_proto::enums::{
    WorkflowExecutionStatus, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};

/// Public methods with a source-derived transaction contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Method {
    /// Replace a running execution under terminate-existing.
    Start,
    /// Replace a running execution and signal the created execution.
    SignalWithStart,
    /// Reconstruct a new execution from a completed workflow task.
    Reset,
    /// Complete a workflow activity addressed by its public activity ID.
    RespondActivityTaskCompletedById,
}

/// Identity relative to the call, independent of backend run identifiers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Role {
    /// Execution bound to the workflow ID before the transaction.
    Current,
    /// Reset source when it differs from the current execution.
    Base,
    /// Execution created by this transaction.
    New,
    /// Execution containing the addressed activity, which need not be current.
    ActivityRun,
}

/// Public changes that must share a single admissible observation point.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    /// Record the start of the addressed, previously unstarted activity.
    FabricateActivityStart,
    /// Record completion and remove the addressed pending activity.
    CompleteActivity,
    /// Schedule a workflow task unless one is pending or the workflow is paused.
    EnsureWorkflowTask,
    /// Close the running execution by termination.
    Terminate,
    /// Record the reset successor on the base execution, terminating it if running.
    LinkReset {
        /// The base is also a running current execution.
        terminate: bool,
    },
    /// Create the successor and make it current, including its initial signal.
    Create {
        /// The initial signal belongs to the same transaction.
        signalled: bool,
    },
}

/// Independently sourced effect; errors admit all or none of `changes`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
    /// Catalog key carrying the source-only evidence.
    pub rule: String,
    /// Every required public change, with aliased current/base roles collapsed.
    pub changes: Vec<(Role, Change)>,
}

/// Public lifecycle state of the addressed activity before the update.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityState {
    /// There is no pending activity with this ID.
    Absent,
    /// Scheduled, with no started event yet.
    Scheduled,
    /// A worker or a previous completion attempt has started the activity.
    Started,
}

/// Select the by-ID fabrication contract independently of workflow-ID policies.
///
/// The frontend supplies an empty scheduled event ID (`service/frontend/
/// workflow_handler.go:1691-1707,1741-1754 @ v1.31.0`). The history update resolves
/// the activity ID and fabricates a start only for an unstarted activity
/// (`service/history/api/respondactivitytaskcompleted/api.go:64-128 @ v1.31.0`).
/// Workflow-task creation is conditional on no pending task and no pause
/// (`service/history/api/update_workflow_util.go:79-89 @ v1.31.0`). All changes
/// persist together; refusal before persistence changes nothing, and an unknown
/// outcome admits all or none (`update_workflow_util.go:70-118 @ v1.31.0`).
pub fn select_activity(method: Method, state: ActivityState) -> Option<Contract> {
    (method == Method::RespondActivityTaskCompletedById && state == ActivityState::Scheduled).then(
        || Contract {
            rule: "atomicity.activity-completion-by-id".into(),
            changes: vec![
                (Role::ActivityRun, Change::FabricateActivityStart),
                (Role::ActivityRun, Change::CompleteActivity),
                (Role::ActivityRun, Change::EnsureWorkflowTask),
            ],
        },
    )
}

/// Select from upstream policies and the current execution's observed status.
///
/// Policy validation precedes persistence (`service/frontend/workflow_handler.go:
/// 6184-6197 @ v1.31.0`). The legacy policy migrates to terminate-existing
/// (`service/history/api/workflow_id_dedup.go:251-263 @ v1.31.0`). Closed or absent
/// executions do not select a replacement contract. Reset requires a current run;
/// `base_is_current` collapses its base and current identities.
#[allow(deprecated)] // The public contract includes the legacy upstream reuse policy.
pub fn select(
    method: Method,
    conflict: WorkflowIdConflictPolicy,
    reuse: WorkflowIdReusePolicy,
    current: Option<WorkflowExecutionStatus>,
    base_is_current: bool,
) -> Option<Contract> {
    if method == Method::RespondActivityTaskCompletedById {
        return None;
    }
    let running = current == Some(WorkflowExecutionStatus::Running);
    if method == Method::Reset {
        current?;
        let mut changes = vec![(
            if base_is_current {
                Role::Current
            } else {
                Role::Base
            },
            Change::LinkReset {
                terminate: base_is_current && running,
            },
        )];
        if !base_is_current && running {
            changes.push((Role::Current, Change::Terminate));
        }
        changes.push((Role::New, Change::Create { signalled: false }));
        return Some(Contract {
            rule: "atomicity.reset".into(),
            changes,
        });
    }
    // Explicit conflict policy with the deprecated reuse policy is refused by
    // admission, as is terminate-existing combined with reject-duplicate.
    let legacy = reuse == WorkflowIdReusePolicy::TerminateIfRunning;
    if !running
        || legacy && conflict != WorkflowIdConflictPolicy::Unspecified
        || conflict == WorkflowIdConflictPolicy::TerminateExisting
            && reuse == WorkflowIdReusePolicy::RejectDuplicate
        || !legacy && conflict != WorkflowIdConflictPolicy::TerminateExisting
    {
        return None;
    }
    Some(Contract {
        rule: match method {
            Method::Start => "atomicity.start-replacement",
            Method::SignalWithStart => "atomicity.signal-with-start-replacement",
            Method::Reset => unreachable!("reset selected above"),
            Method::RespondActivityTaskCompletedById => unreachable!("activity requires its state"),
        }
        .into(),
        changes: vec![
            (Role::Current, Change::Terminate),
            (
                Role::New,
                Change::Create {
                    signalled: method == Method::SignalWithStart,
                },
            ),
        ],
    })
}
