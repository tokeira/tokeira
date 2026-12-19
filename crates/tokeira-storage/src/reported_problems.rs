//! Workflow task problems shared by Describe and the visibility image.
//!
//! Transient retries can reach the threshold without a new history event.
//! Both readers therefore use the committed counter and the most recent
//! non-transient cause, including on a close without a successful task
//! (service/history/workflow/workflow_task_state_machine.go:930-952,1003-1019,1048-1093
//! and service/history/workflow/util.go:107-124 @ v1.32.0).

#[cfg(feature = "conformance")]
use std::sync::OnceLock;
use tokeira_kernel::{WorkflowState, WorkflowTaskProblem};
use tokeira_types::{SearchAttrValue, SearchAttributes};

/// Namespace default for system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute
/// (common/dynamicconfig/constants.go:368-373 @ v1.32.0).
pub const REPORTED_PROBLEMS_THRESHOLD: u32 = 5;

#[cfg(feature = "conformance")]
static THRESHOLD: OnceLock<fn(&str) -> Option<i64>> = OnceLock::new();

/// Connect the conformance harness before serving. Only the first reader is
/// installed, so repeated setup cannot change the source of overrides.
#[cfg(feature = "conformance")]
pub fn install_threshold_reader(read: fn(&str) -> Option<i64>) {
    let _ = THRESHOLD.set(read);
}

/// Read the current harness override at each observation. Production always
/// uses the release default, independent of the caller and backend.
pub fn reported_problems_threshold() -> u32 {
    #[cfg(feature = "conformance")]
    if let Some(read) = THRESHOLD.get()
        && let Some(value) =
            read("system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute")
        && let Ok(threshold) = u32::try_from(value)
    {
        return threshold;
    }
    REPORTED_PROBLEMS_THRESHOLD
}

/// The problem visible for one run at the reporting threshold.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTaskReportedProblem {
    /// Counted failures and timeouts since the last successful workflow task.
    pub attempts_since_last_success: u32,
    /// Transient attempts leave the recorded failure or timeout unchanged.
    pub problem: WorkflowTaskProblem,
}

/// A successful task clears the counter. A zero threshold disables reporting
/// (service/history/workflow/workflow_task_state_machine.go:873-878,1088-1093 @ v1.32.0).
pub fn reported_problem_from_state(state: &WorkflowState) -> Option<WorkflowTaskReportedProblem> {
    let threshold = reported_problems_threshold();
    if threshold == 0 || state.workflow_task_attempts_since_last_success < threshold {
        return None;
    }
    state
        .last_workflow_task_problem
        .clone()
        .map(|problem| WorkflowTaskReportedProblem {
            attempts_since_last_success: state.workflow_task_attempts_since_last_success,
            problem,
        })
}

/// Overlay the server's category and cause on a fresh copy of the run's
/// attributes. Keeping the derived pair out of workflow state prevents a
/// successor from inheriting its predecessor's problems
/// (service/history/workflow/mutable_state_impl.go:2738-2752,7002-7017,7045-7066 @ v1.32.0).
pub fn apply_reported_problem_search_attribute(
    search_attributes: &mut SearchAttributes,
    problem: Option<WorkflowTaskReportedProblem>,
) {
    let Some(problem) = problem else {
        return;
    };
    let entries = match &problem.problem {
        WorkflowTaskProblem::Failed(cause) => vec![
            "category=WorkflowTaskFailed".to_string(),
            format!("cause=WorkflowTaskFailedCause{}", cause.as_str()),
        ],
        WorkflowTaskProblem::TimedOutStartToClose => vec![
            "category=WorkflowTaskTimedOut".to_string(),
            "cause=WorkflowTaskTimedOutCauseStartToClose".to_string(),
        ],
    };
    search_attributes.0.insert(
        "TemporalReportedProblems".to_string(),
        SearchAttrValue::KeywordList(entries),
    );
}
