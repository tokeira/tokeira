use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    AdmittedUpdateRequest, HistoryEvent, HistoryEventKind, UpdateAdmittedOrigin, UpdateEventOutcome,
};
use tokeira_types::{Payload, Payloads};

use crate::lane::collect_reset_reapply;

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
                outcome: UpdateEventOutcome::Success(payloads.clone()),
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
        prop_assert_eq!(collect_reset_reapply(&base, fork, false, exclude_update), expected);
    }
}
