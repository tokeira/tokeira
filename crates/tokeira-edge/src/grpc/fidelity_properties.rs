//! Wire-level properties for execution links and update validation.

use proptest::prelude::*;
use tokeira_proto::public::temporal::api::update::v1 as update;

use super::*;
use crate::translate::{
    ExecuteMultiOperationResponse, SignalWithStartWorkflowExecutionResponse,
    SignalWorkflowExecutionResponse, UpdateLifecycleStageDto, UpdateOutcomeDto, UpdateRefDto,
    UpdateWorkflowExecutionResponse,
};

fn update_response(run: RunId, workflow_id: &str, outcome: u8) -> UpdateWorkflowExecutionResponse {
    UpdateWorkflowExecutionResponse {
        update_ref: UpdateRefDto {
            workflow_id: workflow_id.into(),
            run_id: run.0.to_string(),
            update_id: "update".into(),
        },
        stage: if outcome == 0 {
            UpdateLifecycleStageDto::Accepted
        } else {
            UpdateLifecycleStageDto::Completed
        },
        outcome: match outcome {
            0 => None,
            1 => Some(UpdateOutcomeDto::Completed {
                accepted_event_id: 5,
                result: Payloads::default(),
            }),
            2 => Some(UpdateOutcomeDto::Rejected {
                accepted_event_id: 0,
                failure: tokeira_types::Payload::new(b"failure".to_vec()),
            }),
            3 => Some(UpdateOutcomeDto::AcceptedRunClosed),
            _ => Some(UpdateOutcomeDto::RejectedUnprocessed),
        },
    }
}

fn assert_request_link(
    link: proto_common::Link,
    namespace: &str,
    workflow_id: &str,
    run: RunId,
    request_id: &str,
    event_type: i32,
) {
    let Some(proto_common::link::Variant::WorkflowEvent(event)) = link.variant else {
        panic!("workflow event link")
    };
    assert_eq!(event.namespace, namespace);
    assert_eq!(event.workflow_id, workflow_id);
    assert_eq!(event.run_id, run.0.to_string());
    let Some(proto_common::link::workflow_event::Reference::RequestIdRef(reference)) =
        event.reference
    else {
        panic!("request id reference")
    };
    assert_eq!(reference.request_id, request_id);
    assert_eq!(reference.event_type, event_type);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-lifecycle-fidelity, Property 3: total-updates limit at admission
    // The complete interpolated limit error survives multi-operation wrapping
    // (service/history/workflow/update/registry.go:438-449 @ v1.32.0).
    #[test]
    fn update_limit_failure_retains_operation_shape(limit in 0usize..2001) {
        let exceeded = tokeira_kernel::limits::UpdateLimitExceeded::total(limit);
        let status = multi_operation_failure_to_status(crate::translate::MultiOperationFailure::Update {
            started: false, error: crate::errors::EdgeError::from(anyhow::Error::new(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::UpdateLimitExceeded(exceeded.clone())))),
        });
        prop_assert_eq!(status.code(), Code::FailedPrecondition);
        prop_assert_eq!(status.message(), "Update-with-Start could not be executed.");
        let details = RpcStatus::decode(status.details()).unwrap();
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(details.details[0].value.as_slice()).unwrap();
        prop_assert_eq!(failure.statuses.len(), 2);
        prop_assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
        prop_assert_eq!(&failure.statuses[0].message, "Operation was aborted.");
        prop_assert_eq!(failure.statuses[1].code, Code::FailedPrecondition as i32);
        prop_assert_eq!(&failure.statuses[1].message, &exceeded.to_string());
    }

    // Feature: v132-lifecycle-fidelity, Property 20: eager dispatch guards
    // The wire compatibility flag reaches the command the kernel's guard reads
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:528-549 @ v1.32.0).
    #[test]
    fn eager_build_compatibility_flag_reaches_delivery(flags in prop::collection::vec(any::<bool>(), 0..16)) {
        let mut expected = std::collections::HashSet::new();
        let commands = flags.into_iter().enumerate().map(|(index, compatible)| {
            let activity_id = format!("activity-{index}");
            if compatible { expected.insert(activity_id.clone()); }
            command::Command {
                command_type: enums::CommandType::ScheduleActivityTask as i32,
                attributes: Some(command::command::Attributes::ScheduleActivityTaskCommandAttributes(command::ScheduleActivityTaskCommandAttributes {
                    activity_id, activity_type: Some(proto_common::ActivityType { name: "activity".into() }),
                    task_queue: Some(taskqueue_proto::TaskQueue { name: "queue".into(), ..Default::default() }),
                    request_eager_execution: true, use_workflow_build_id: compatible,
                    schedule_to_close_timeout: Some(prost_types::Duration { seconds: 30, nanos: 0 }), ..Default::default()
                })), ..Default::default()
            }
        }).collect();
        let result = respond_completed_request_to_edge(workflowservice::RespondWorkflowTaskCompletedRequest { namespace: "default".into(), commands, ..Default::default() }).unwrap();
        let compatible: std::collections::HashSet<String> = result.commands.iter().filter_map(|command| match command.semantic_command() {
            tokeira_kernel::WorkflowCommand::ScheduleActivity { activity_id, use_workflow_build_id: true, .. } => Some(activity_id.clone()),
            _ => None,
        }).collect();
        prop_assert_eq!(compatible, expected);
    }

    // Feature: v132-lifecycle-fidelity, Property 5: running-workflow start leg
    // Only a started run names the chain head; only an already-completed update drops
    // both links (service/history/api/multioperation/api.go:193-205, 333-339;
    // service/history/api/startworkflow/api.go:543-549 @ v1.32.0).
    #[test]
    fn start_leg_shape_follows_how_it_resolved(leg in 0u8..3, outcome in 0u8..5, run in any::<u128>(), chain in any::<u128>(), namespace in "[a-z]{1,20}", workflow_id in "[a-z]{1,20}") {
        let run = RunId(Uuid::from_u128(run));
        let chain = RunId(Uuid::from_u128(chain));
        let (started, update_already_completed) = (leg == 0, leg == 2);
        let status = if update_already_completed { ExecutionStatus::Completed } else { ExecutionStatus::Running };
        let response = multi_operation_response_to_proto(ExecuteMultiOperationResponse {
            run_id: run, first_execution_run_id: chain, started, update_already_completed, status,
            update: update_response(run, &workflow_id, outcome),
        }, &namespace, "request");
        let Some(workflowservice::execute_multi_operation_response::response::Response::StartWorkflow(start)) = response.responses[0].response.as_ref() else { panic!("start leg") };
        let Some(workflowservice::execute_multi_operation_response::response::Response::UpdateWorkflow(update)) = response.responses[1].response.as_ref() else { panic!("update leg") };
        prop_assert_eq!(start.started, started);
        prop_assert_eq!(start.status, execution_status_to_proto(status));
        prop_assert_eq!(&start.run_id, &run.0.to_string());
        prop_assert_eq!(&start.first_execution_run_id, &if started { chain.0.to_string() } else { String::new() });
        if update_already_completed {
            prop_assert!(start.link.is_none());
            prop_assert!(update.link.is_none());
            return Ok(());
        }
        prop_assert_eq!(&update.link, &update_response_to_proto(update_response(run, &workflow_id, outcome), &namespace, "request").link);
        let Some(proto_common::link::Variant::WorkflowEvent(event)) = start.link.as_ref().and_then(|link| link.variant.as_ref()) else { panic!("start link") };
        prop_assert_eq!(&event.namespace, &namespace);
        prop_assert_eq!(&event.workflow_id, &workflow_id);
        prop_assert_eq!(&event.run_id, &run.0.to_string());
        let Some(proto_common::link::workflow_event::Reference::EventRef(reference)) = &event.reference else { panic!("event reference") };
        prop_assert_eq!(reference.event_id, 1);
        prop_assert_eq!(reference.event_type, enums::EventType::WorkflowExecutionStarted as i32);
    }

    // Feature: v132-lifecycle-fidelity, Property 6: update response link by outcome
    // Completed failures name the workflow; accepted/success outcomes name the
    // request's acceptance (service/history/api/updateworkflow/api.go:277-303 @ v1.32.0).
    #[test]
    fn update_link_matches_outcome(outcome in 0u8..5, run in any::<u128>(), namespace in "[a-z]{1,20}", workflow_id in "[a-z]{1,20}", id in "[a-z]{0,32}") {
        let run = RunId(Uuid::from_u128(run));
        let response = update_response_to_proto(update_response(run, &workflow_id, outcome), &namespace, &id);
        let link = response.link.unwrap();
        if outcome >= 2 {
            let Some(proto_common::link::Variant::Workflow(workflow)) = link.variant else { panic!("workflow link") };
            prop_assert_eq!(workflow.namespace, namespace);
            prop_assert_eq!(workflow.workflow_id, workflow_id);
            prop_assert_eq!(workflow.run_id, run.0.to_string());
            prop_assert_eq!(workflow.reason, "Update rejected");
        } else {
            assert_request_link(link, &namespace, &workflow_id, run, &id, enums::EventType::WorkflowExecutionUpdateAccepted as i32);
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 7: signal links are unconditional and idempotent
    // No config read governs response links (service/history/api/signalworkflow/api.go:115-122;
    // service/frontend/workflow_handler.go:2386 @ v1.32.0).
    #[test]
    fn both_signal_responses_name_the_resolved_run(run in any::<u128>(), namespace in "[a-z]{1,20}", workflow_id in "[a-z]{1,20}", id in "[a-z]{1,32}", started in any::<bool>()) {
        let run = RunId(Uuid::from_u128(run));
        let signal = SignalWorkflowExecutionResponse { accepted: true, transition_seq: 1, last_event_id: 3, run_id: Some(run), request_id: id.clone() };
        let response = signal_response_to_proto(signal.clone(), namespace.clone(), workflow_id.clone());
        let retried = signal_response_to_proto(signal, namespace.clone(), workflow_id.clone());
        prop_assert_eq!(&response, &retried);
        let sws = signal_with_start_response_to_proto(SignalWithStartWorkflowExecutionResponse {
            run_id: run, first_execution_run_id: run, started, request_id: id.clone(),
        }, namespace.clone(), workflow_id.clone());
        prop_assert_eq!(&response.link, &sws.signal_link);
        assert_request_link(response.link.unwrap(), &namespace, &workflow_id, run, &id, enums::EventType::WorkflowExecutionSignaled as i32);
    }

    // Feature: v132-lifecycle-fidelity, Property 11: callback precondition
    // Translation carries whether callbacks come without a request id and
    // otherwise translates as if there were none; the refusal it leads to is the
    // complete INVALID_ARGUMENT, alone or as the update leg of a multi-operation
    // (service/history/workflow/update/validation.go:47-54, update.go:384-395;
    // service/history/api/multioperation/api.go:399-418 @ v1.32.0).
    #[test]
    fn callbacks_without_request_id_travel_to_the_runtime(callbacks in 0usize..5, id in "[a-z]{0,24}") {
        let request = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "default".into(), workflow_execution: Some(proto_common::WorkflowExecution { workflow_id: "workflow".into(), run_id: String::new() }),
            request: Some(update::Request {
                request_id: id.clone(), completion_callbacks: vec![proto_common::Callback::default(); callbacks],
                meta: Some(update::Meta { update_id: "update".into(), identity: "client".into() }),
                input: Some(update::Input { name: "handler".into(), ..Default::default() }), ..Default::default()
            }), ..Default::default()
        };
        let accepted = update_request_to_edge(request.clone()).unwrap();
        prop_assert_eq!(accepted.callbacks_without_request_id, callbacks > 0 && id.is_empty());
        let mut without_callbacks = request;
        without_callbacks.request.as_mut().unwrap().completion_callbacks.clear();
        // The measured size is the request's as received, callbacks included.
        let mut expected = update_request_to_edge(without_callbacks).unwrap();
        expected.request_bytes = accepted.request_bytes;
        expected.callbacks_without_request_id = accepted.callbacks_without_request_id;
        prop_assert_eq!(accepted, expected);

        let refusal = || crate::errors::EdgeError::from(anyhow::Error::new(tokeira_runtime::UpdateCallbacksWithoutRequestId));
        let status = Status::from(refusal());
        prop_assert_eq!(status.code(), Code::InvalidArgument);
        prop_assert_eq!(status.message(), tokeira_kernel::UPDATE_CALLBACKS_WITHOUT_REQUEST_ID);
        let status = multi_operation_failure_to_status(crate::translate::MultiOperationFailure::Update {
            started: false, error: refusal(),
        });
        let details = RpcStatus::decode(status.details()).unwrap();
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(details.details[0].value.as_slice()).unwrap();
        prop_assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
        prop_assert_eq!(failure.statuses[1].code, Code::InvalidArgument as i32);
        prop_assert_eq!(&failure.statuses[1].message, tokeira_kernel::UPDATE_CALLBACKS_WITHOUT_REQUEST_ID);
    }

    // Feature: v132-lifecycle-fidelity, Property 23: the worker's update request carries the identity and no header
    // Translation keeps the update's input header and the caller's identity,
    // and the request message the worker receives carries the identity, name
    // and arguments as sent and no header, which the update's accepted event
    // does not record (service/frontend/workflow_handler.go:5428-5479;
    // service/history/workflow/update/update.go:320-352, 563-591 @ v1.32.0).
    #[test]
    fn the_workers_update_request_carries_the_identity_and_no_header(
        fields in proptest::option::of(proptest::collection::btree_map("[a-z]{1,8}", proptest::collection::vec(any::<u8>(), 0..8), 0..3)),
        identity in "[a-z]{0,12}",
        event_id in 1i64..1_000,
    ) {
        let header = fields.map(|fields| proto_common::Header {
            fields: fields.into_iter().map(|(key, data)| (key, proto_common::Payload { data, ..Default::default() })).collect(),
        });
        let input = update::Input { header, name: "handler".into(), args: Some(proto_common::Payloads::default()) };
        let request = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "default".into(), workflow_execution: Some(proto_common::WorkflowExecution { workflow_id: "workflow".into(), run_id: String::new() }),
            request: Some(update::Request {
                meta: Some(update::Meta { update_id: "update".into(), identity: identity.clone() }),
                input: Some(input.clone()), ..Default::default()
            }), ..Default::default()
        };
        let edge = update_request_to_edge(request).unwrap();
        prop_assert_eq!(edge.identity.as_deref(), Some(identity.as_str()).filter(|identity| !identity.is_empty()));
        prop_assert_eq!(edge.header.as_ref().map(tokeira_proto::conversions::common::headers_from_domain), input.header.clone());
        // The runtime holds the identity as the update's caller identity, empty
        // when none was sent.
        let transport = tokeira_runtime::PendingUpdateTransport {
            update_id: edge.update_id, update_name: edge.update_name, input: edge.input,
            header: edge.header, identity: edge.identity.unwrap_or_default(),
        };
        let message = crate::grpc::workflow_dispatch::update_message(&transport, event_id);
        prop_assert_eq!(message.protocol_instance_id.as_str(), "update");
        prop_assert_eq!(message.sequencing_event_id, Some(event_id));
        let body = prost_types::Any::decode(message.body.as_slice()).unwrap();
        prop_assert_eq!(body.type_url.as_str(), "type.googleapis.com/temporal.api.update.v1.Request");
        let sent = update::Request::decode(body.value.as_slice()).unwrap();
        prop_assert_eq!(sent.meta, Some(update::Meta { update_id: "update".into(), identity }));
        prop_assert_eq!(sent.input, Some(update::Input { header: None, ..input }));
    }
}
