//! Transaction selection preserves upstream policy validation and execution roles.

use tokeira_behaviour_model::atomicity::{
    ActivityState, Change, Method, Role, select, select_activity,
};
use tokeira_proto::enums::{
    WorkflowExecutionStatus as Status, WorkflowIdConflictPolicy as Conflict,
    WorkflowIdReusePolicy as Reuse,
};

#[test]
#[allow(deprecated)] // Legacy wire policy remains part of the targeted public API.
fn replacement_policy_and_current_status_table() {
    for method in [Method::Start, Method::SignalWithStart] {
        for conflict in [
            Conflict::Unspecified,
            Conflict::Fail,
            Conflict::UseExisting,
            Conflict::TerminateExisting,
        ] {
            for reuse in [
                Reuse::Unspecified,
                Reuse::AllowDuplicate,
                Reuse::AllowDuplicateFailedOnly,
                Reuse::RejectDuplicate,
                Reuse::TerminateIfRunning,
            ] {
                for current in [
                    None,
                    Some(Status::Running),
                    Some(Status::Completed),
                    Some(Status::Terminated),
                ] {
                    let expected = current == Some(Status::Running)
                        && (reuse == Reuse::TerminateIfRunning
                            && conflict == Conflict::Unspecified
                            || conflict == Conflict::TerminateExisting
                                && !matches!(
                                    reuse,
                                    Reuse::RejectDuplicate | Reuse::TerminateIfRunning
                                ));
                    let contract = select(method, conflict, reuse, current, false);
                    assert_eq!(
                        contract.is_some(),
                        expected,
                        "{method:?} {conflict:?} {reuse:?} {current:?}"
                    );
                    if let Some(contract) = contract {
                        assert_eq!(
                            contract.changes,
                            vec![
                                (Role::Current, Change::Terminate),
                                (
                                    Role::New,
                                    Change::Create {
                                        signalled: method == Method::SignalWithStart
                                    }
                                )
                            ]
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn reset_collapses_aliases_and_does_not_change_a_distinct_closed_current() {
    for same in [false, true] {
        for running in [false, true] {
            let contract = select(
                Method::Reset,
                Conflict::Unspecified,
                Reuse::Unspecified,
                Some(if running {
                    Status::Running
                } else {
                    Status::Completed
                }),
                same,
            )
            .unwrap();
            assert_eq!(contract.changes.len(), if !same && running { 3 } else { 2 });
            assert_eq!(
                contract.changes[0],
                (
                    if same { Role::Current } else { Role::Base },
                    Change::LinkReset {
                        terminate: same && running
                    }
                )
            );
            assert_eq!(
                contract.changes.last(),
                Some(&(Role::New, Change::Create { signalled: false }))
            );
        }
    }
    assert!(
        select(
            Method::Reset,
            Conflict::Unspecified,
            Reuse::Unspecified,
            None,
            false
        )
        .is_none()
    );
}

#[test]
fn activity_fabrication_is_selected_only_for_unstarted_by_id_completion() {
    for method in [
        Method::Start,
        Method::SignalWithStart,
        Method::Reset,
        Method::RespondActivityTaskCompletedById,
    ] {
        for state in [
            ActivityState::Absent,
            ActivityState::Scheduled,
            ActivityState::Started,
        ] {
            let contract = select_activity(method, state);
            assert_eq!(
                contract.is_some(),
                method == Method::RespondActivityTaskCompletedById
                    && state == ActivityState::Scheduled
            );
            if let Some(contract) = contract {
                assert_eq!(contract.rule, "atomicity.activity-completion-by-id");
                assert_eq!(
                    contract.changes,
                    vec![
                        (Role::ActivityRun, Change::FabricateActivityStart),
                        (Role::ActivityRun, Change::CompleteActivity),
                        (Role::ActivityRun, Change::EnsureWorkflowTask)
                    ]
                );
            }
        }
    }
}
