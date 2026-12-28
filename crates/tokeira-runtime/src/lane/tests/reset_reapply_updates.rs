use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    AdmittedUpdateRequest, HistoryEvent, HistoryEventKind, NexusTimeoutType, UpdateAdmittedOrigin,
    UpdateEventOutcome,
};
use tokeira_types::{Payload, Payloads};

use crate::{ResetReapplyExclusions, lane::collect_reset_reapply};

fn request(update_id: &str, extra: &[u8]) -> AdmittedUpdateRequest {
    AdmittedUpdateRequest {
        identity: "client".into(),
        request_id: format!("request-{update_id}"),
        completion_callbacks: vec![extra.to_vec()],
        links: vec![extra.to_vec(), Vec::new()],
        ..AdmittedUpdateRequest::new(
            update_id,
            "handler",
            Payloads(vec![Payload::new(extra.to_vec())]),
        )
    }
}

fn history(kinds: Vec<HistoryEventKind>) -> Vec<HistoryEvent> {
    kinds
        .into_iter()
        .zip(1..)
        .map(|(kind, event_id)| HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind,
        })
        .collect()
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 24: update events record what v1.32.0 records
    // A reset reapplies an accepted update as an admitted event carrying the
    // accepted event's request with origin REAPPLY, an admitted event as it
    // is, and nothing for an accepted event without a request or for a
    // completed event (service/history/ndc/workflow_resetter.go:970-1013
    // @ v1.32.0).
    #[test]
    fn a_reset_reapplies_each_update_with_its_request(
        extra in proptest::collection::vec(any::<u8>(), 0..6),
        admitted_origin in prop_oneof![
            Just(UpdateAdmittedOrigin::Unspecified),
            Just(UpdateAdmittedOrigin::Reapply),
        ],
        fork in 0i64..7,
        exclude_update in any::<bool>(),
        empty_outcome in any::<bool>(),
    ) {
        let payloads = Payloads(vec![Payload::new(extra.clone())]);
        let base = history(vec![
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "accepted".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: 1,
                accepted_request: Some(request("accepted", &extra)),
            },
            HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                request: request("admitted", &extra),
                origin: admitted_origin,
            },
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "admitted".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: 2,
                accepted_request: None,
            },
            HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "admitted".into(),
                identity: "worker".into(),
                update_name: "handler".into(),
                accepted_event_id: 3,
                outcome: if empty_outcome {
                    UpdateEventOutcome::Empty
                } else {
                    UpdateEventOutcome::Success(payloads.clone())
                },
            },
            HistoryEventKind::WorkflowExecutionUpdateAccepted {
                update_id: "earlier-accepted".into(),
                update_name: "handler".into(),
                input: payloads.clone(),
                accepted_request_sequencing_event_id: 4,
            },
            HistoryEventKind::WorkflowExecutionUpdateAdmitted {
                update_id: "earlier-admitted".into(),
                update_name: "handler".into(),
                input: payloads.clone(),
            },
        ]);
        let reapplied = |request, origin| HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request,
            origin,
        };
        let expected = [
            Some(reapplied(request("accepted", &extra), UpdateAdmittedOrigin::Reapply)),
            Some(reapplied(request("admitted", &extra), admitted_origin)),
            None,
            None,
            Some(reapplied(
                AdmittedUpdateRequest::new("earlier-accepted", "handler", payloads.clone()),
                UpdateAdmittedOrigin::Reapply,
            )),
            Some(reapplied(
                AdmittedUpdateRequest::new("earlier-admitted", "handler", payloads),
                UpdateAdmittedOrigin::Reapply,
            )),
        ];
        let expected: Vec<_> = if exclude_update {
            Vec::new()
        } else {
            expected
                .into_iter()
                .zip(1i64..)
                .filter(|(_, event_id)| *event_id > fork)
                .filter_map(|(kind, _)| kind)
                .collect()
        };
        let exclusions = ResetReapplyExclusions {
            update: exclude_update,
            ..Default::default()
        };
        prop_assert_eq!(collect_reset_reapply(&base, fork, exclusions), expected);
    }
}

// NONE excludes only signals and updates. Neither flag gates child events
// (service/history/api/resetworkflow/api.go:233-259 @ v1.32.0,
// service/history/ndc/workflow_resetter.go:1088-1102 @ v1.32.0).
#[test]
fn excluding_signals_and_updates_keeps_child_events() {
    let failed = HistoryEventKind::StartChildWorkflowExecutionFailed {
        child_workflow_id: tokeira_types::WorkflowId("child".into()),
        initiated_event_id: 1,
        namespace_id: tokeira_types::NamespaceId::new(),
        namespace: None,
        workflow_type: tokeira_types::WorkflowType("child-workflow".into()),
        cause: "WORKFLOW_ALREADY_EXISTS".into(),
    };
    let signaled = HistoryEventKind::WorkflowExecutionSignaled {
        signal_name: "signal".into(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request_id: "signal-request".into(),
        identity: None,
    };
    let base = history(vec![signaled.clone(), failed.clone()]);
    assert_eq!(
        collect_reset_reapply(&base, 0, ResetReapplyExclusions::default()),
        vec![signaled, failed.clone()]
    );
    let none = ResetReapplyExclusions {
        signal: true,
        update: true,
        ..Default::default()
    };
    assert_eq!(collect_reset_reapply(&base, 0, none), vec![failed]);
}

// The start and every outcome are reapplied unless Nexus is excluded. The
// schedule and the cancel-request events never are
// (components/nexusoperations/events.go @ v1.32.0).
#[test]
fn only_the_nexus_exclusion_drops_what_a_handler_did() {
    let operation_id = String::from("request");
    let failure = Payload::new(b"failure".to_vec());
    let reapplied = vec![
        HistoryEventKind::NexusOperationStarted {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            operation_token: "token".into(),
            links: Vec::new(),
        },
        HistoryEventKind::NexusOperationCompleted {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            result: Payloads::default(),
            links: Vec::new(),
        },
        HistoryEventKind::NexusOperationFailed {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            failure: failure.clone(),
        },
        HistoryEventKind::NexusOperationCanceled {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            operation_token: "token".into(),
        },
        HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            failure: failure.clone(),
        },
        HistoryEventKind::NexusOperationTimedOut {
            operation_id: operation_id.clone(),
            scheduled_event_id: 1,
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            operation_token: "token".into(),
            timeout_type: NexusTimeoutType::ScheduleToClose,
        },
    ];
    let mut kinds = vec![
        HistoryEventKind::NexusOperationScheduled {
            workflow_task_completed_event_id: 1,
            operation_id,
            endpoint: "endpoint".into(),
            endpoint_id: "endpoint-id".into(),
            service: "service".into(),
            operation: "operation".into(),
            input: Payloads::default(),
            nexus_header: Default::default(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        },
        HistoryEventKind::NexusOperationCancelRequested {
            scheduled_event_id: 1,
            workflow_task_completed_event_id: 1,
        },
        HistoryEventKind::NexusOperationCancelRequestCompleted {
            requested_event_id: 2,
            scheduled_event_id: 1,
        },
        HistoryEventKind::NexusOperationCancelRequestFailed {
            requested_event_id: 2,
            scheduled_event_id: 1,
            failure,
        },
    ];
    kinds.extend(reapplied.clone());
    let base = history(kinds);
    let signals_and_updates = ResetReapplyExclusions {
        signal: true,
        update: true,
        ..Default::default()
    };
    for kept in [ResetReapplyExclusions::default(), signals_and_updates] {
        assert_eq!(collect_reset_reapply(&base, 0, kept), reapplied);
    }
    let nexus = ResetReapplyExclusions {
        nexus: true,
        ..Default::default()
    };
    let all = ResetReapplyExclusions {
        all: true,
        ..Default::default()
    };
    for dropped in [nexus, all] {
        assert_eq!(collect_reset_reapply(&base, 0, dropped), []);
    }
    assert_eq!(
        collect_reset_reapply(&base, 5, ResetReapplyExclusions::default()),
        reapplied[1..]
    );
}
