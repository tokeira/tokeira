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
            4 => Some(UpdateOutcomeDto::RejectedUnprocessed),
            5 => Some(UpdateOutcomeDto::Rejected {
                accepted_event_id: 0,
                failure: tokeira_proto::conversions::common::absent_failure_payload(),
            }),
            _ => Some(UpdateOutcomeDto::CompletedEmpty {
                accepted_event_id: 5,
            }),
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
    fn start_leg_shape_follows_how_it_resolved(leg in 0u8..3, outcome in 0u8..6, run in any::<u128>(), chain in any::<u128>(), namespace in "[a-z]{1,20}", workflow_id in "[a-z]{1,20}") {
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
    // Completed failures name the workflow. Accepted, successful and empty
    // outcomes name the request's acceptance, and so does a rejection that
    // gives no failure, which the client reads as an empty one. A completed
    // update always has an outcome, which an empty one sets without a value
    // (service/history/api/updateworkflow/api.go:276-311 @ v1.32.0).
    #[test]
    fn update_link_matches_outcome(outcome in 0u8..7, run in any::<u128>(), namespace in "[a-z]{1,20}", workflow_id in "[a-z]{1,20}", id in "[a-z]{0,32}") {
        let run = RunId(Uuid::from_u128(run));
        let response = update_response_to_proto(update_response(run, &workflow_id, outcome), &namespace, &id);
        prop_assert_eq!(response.outcome.is_some(), outcome > 0);
        prop_assert_eq!(response.outcome == Some(update::Outcome { value: None }), outcome == 6);
        prop_assert_eq!(response.outcome == Some(update::Outcome { value: Some(update::outcome::Value::Failure(Default::default())) }), outcome == 5);
        let link = response.link.unwrap();
        if (2..5).contains(&outcome) {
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
    // Translation carries the callbacks as sent and whether they come without
    // a request id, and changes nothing else; the refusal it leads to is the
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
        prop_assert_eq!(accepted.completion_callbacks.len(), callbacks);
        expected.completion_callbacks = accepted.completion_callbacks.clone();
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

    // Feature: v132-lifecycle-fidelity, Property 23: the worker's update request is the request history records
    // The request the worker receives is the request as sent, and it equals
    // the request an SDK rebuilds from history: the accepted event's
    // `accepted_request`, the request a worker echoes for an update the owner
    // no longer holds, and the admitted event's request where the accepted
    // event has none (service/frontend/workflow_handler.go:5428-5479;
    // service/history/workflow/update/update.go:320-352, 563-591, 625-647;
    // service/history/ndc/workflow_resetter.go:970-1013 @ v1.32.0).
    #[test]
    fn the_workers_update_request_is_the_request_history_records(
        // Header payloads, each with metadata values of any bytes, UTF-8 or not.
        fields in proptest::option::of(proptest::collection::btree_map(
            "[a-z]{1,8}",
            (proptest::collection::vec(any::<u8>(), 0..8), proptest::collection::btree_map("[a-z]{1,6}", proptest::collection::vec(any::<u8>(), 0..8), 0..3)),
            0..3,
        )),
        identity in "[a-z]{0,12}",
        request_id in "[a-z]{0,12}",
        callback_urls in proptest::collection::vec("[A-Za-z]{1,12}", 0..3),
        link_ids in proptest::collection::vec("[a-z]{1,8}", 0..3),
        // No arguments field, an empty one, or payloads: three different
        // requests on the wire. Metadata values are any bytes, UTF-8 or not.
        args in proptest::option::of(proptest::collection::vec(
            (proptest::collection::vec(any::<u8>(), 0..8), proptest::collection::btree_map("[a-z]{1,6}", proptest::collection::vec(any::<u8>(), 0..8), 0..3)),
            0..3,
        )),
        event_id in 1i64..1_000,
    ) {
        let args = args.map(|payloads| proto_common::Payloads {
            payloads: payloads.into_iter().map(|(data, metadata)| proto_common::Payload {
                data, metadata, ..Default::default()
            }).collect(),
        });
        let header = fields.map(|fields| proto_common::Header {
            fields: fields.into_iter().map(|(key, (data, metadata))| (key, proto_common::Payload { data, metadata, ..Default::default() })).collect(),
        });
        let link = |id: &String| proto_common::Link {
            variant: Some(proto_common::link::Variant::Workflow(proto_common::link::Workflow {
                namespace: "default".into(), workflow_id: id.clone(), ..Default::default()
            })),
        };
        let links: Vec<_> = link_ids.iter().map(link).collect();
        // Header names keep their case, and an internal callback is kept as sent.
        let mut completion_callbacks: Vec<_> = callback_urls.iter().map(|url| proto_common::Callback {
            variant: Some(proto_common::callback::Variant::Nexus(proto_common::callback::Nexus {
                url: url.clone(), header: [("Token-Header".to_string(), url.clone())].into(),
            })),
            links: links.clone(),
        }).collect();
        completion_callbacks.push(proto_common::Callback {
            variant: Some(proto_common::callback::Variant::Internal(proto_common::callback::Internal { data: vec![1, 2, 3] })),
            links: links.clone(),
        });
        let as_sent = update::Request {
            // A request with callbacks needs a request id to be admitted.
            request_id: format!("r{request_id}"), completion_callbacks, links,
            meta: Some(update::Meta { update_id: "update".into(), identity: identity.clone() }),
            input: Some(update::Input { header, name: "handler".into(), args }),
        };
        let edge = update_request_to_edge(workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "default".into(), workflow_execution: Some(proto_common::WorkflowExecution { workflow_id: "workflow".into(), run_id: String::new() }),
            request: Some(as_sent.clone()), ..Default::default()
        }).unwrap();
        prop_assert_eq!(edge.identity.as_deref(), Some(identity.as_str()).filter(|identity| !identity.is_empty()));
        let admitted = tokeira_runtime::AdmittedUpdateRequest {
            update_id: edge.update_id, identity: edge.identity.unwrap_or_default(), update_name: edge.update_name,
            header: edge.header, input: edge.input, request_id: edge.request_id,
            completion_callbacks: edge.completion_callbacks, links: edge.links,
        };

        let message = crate::grpc::workflow_dispatch::update_message(&admitted, event_id);
        prop_assert_eq!(message.protocol_instance_id.as_str(), "update");
        prop_assert_eq!(message.sequencing_event_id, Some(event_id));
        let body = prost_types::Any::decode(message.body.as_slice()).unwrap();
        prop_assert_eq!(body.type_url.as_str(), "type.googleapis.com/temporal.api.update.v1.Request");
        let received = update::Request::decode(body.value.as_slice()).unwrap();
        prop_assert_eq!(&received, &as_sent);

        let event = |kind| tokeira_kernel::HistoryEvent { event_group_markers: Vec::new(), user_metadata: None, event_id, happened_at: time::OffsetDateTime::UNIX_EPOCH, kind };
        let serialized = |kind| tokeira_proto::history::History::decode(crate::translate::history_serializer::serialize_history(&[event(kind)]).as_slice()).unwrap().events.remove(0);
        let accepted = serialized(tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
            update_id: "update".into(), update_name: "handler".into(),
            accepted_request_sequencing_event_id: event_id, accepted_request: Some(admitted.clone()),
        });
        // The accepted event's own links are those of its Nexus callbacks.
        prop_assert_eq!(accepted.links.len(), callback_urls.len() * link_ids.len());
        let Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(accepted)) = accepted.attributes else {
            return Err(TestCaseError::fail("accepted attributes"));
        };
        prop_assert_eq!(accepted.accepted_request.as_ref(), Some(&received));

        // An update the owner no longer holds is accepted with the request the
        // worker echoes, which is the request it received.
        let acceptance = update::Acceptance {
            accepted_request_message_id: message.id.clone(), accepted_request_sequencing_event_id: event_id,
            accepted_request: Some(received.clone()),
        };
        let echoed = crate::grpc::translate::update_message_body(
            "Acceptance", &acceptance.encode_to_vec(), "update".into(),
        ).unwrap();
        prop_assert_eq!(echoed, tokeira_kernel::UpdateProtocolBody::Accepted {
            update_id: "update".into(), accepted_request: Some(admitted.clone()), sequencing_event_id: event_id,
        });
        // The run refuses one that doesn't name the request's message
        // (update/validation.go:73-79 @ v1.32.0).
        for accepted_request in [None, Some(received.clone())] {
            let has_request = accepted_request.is_some();
            let unnamed = update::Acceptance {
                accepted_request_message_id: String::new(), accepted_request_sequencing_event_id: event_id,
                accepted_request,
            };
            let decoded = crate::grpc::translate::update_message_body(
                "Acceptance", &unnamed.encode_to_vec(), "update".into(),
            ).unwrap();
            prop_assert_eq!(decoded, tokeira_kernel::UpdateProtocolBody::AcceptedWithoutMessageId {
                update_id: "update".into(), has_request, sequencing_event_id: event_id,
            });
        }

        // A worker's response carries its meta's update ID to the kernel's
        // check, and no meta as none (update/validation.go:80-88 @ v1.32.0).
        for meta in [None, Some(update::Meta { update_id: message.id.clone(), identity: "worker".into() })] {
            let response = update::Response {
                meta: meta.clone(),
                outcome: Some(update::Outcome { value: Some(update::outcome::Value::Success(Default::default())) }),
            };
            let body = crate::grpc::translate::update_message_body(
                "Response", &response.encode_to_vec(), "update".into(),
            ).unwrap();
            prop_assert_eq!(body, tokeira_kernel::UpdateProtocolBody::Completed {
                update_id: "update".into(), result: Default::default(), failure: None,
                identity: meta.as_ref().map(|meta| meta.identity.clone()).unwrap_or_default(),
                meta_update_id: meta.as_ref().map(|meta| meta.update_id.clone()),
            });
            // An outcome that is set but holds nothing is an outcome.
            let response = update::Response { meta: meta.clone(), outcome: Some(update::Outcome { value: None }) };
            let body = crate::grpc::translate::update_message_body(
                "Response", &response.encode_to_vec(), "update".into(),
            ).unwrap();
            prop_assert_eq!(body, tokeira_kernel::UpdateProtocolBody::CompletedWithEmptyOutcome {
                update_id: "update".into(),
                identity: meta.as_ref().map(|meta| meta.identity.clone()).unwrap_or_default(),
                meta_update_id: meta.map(|meta| meta.update_id),
            });
        }
        // A response without an outcome goes to the run, which fails the
        // workflow task after the meta checks (update/validation.go:80-88 @ v1.32.0).
        let response = update::Response {
            meta: Some(update::Meta { update_id: message.id.clone(), identity: "worker".into() }),
            outcome: None,
        };
        let without_outcome = crate::grpc::translate::update_message_body(
            "Response", &response.encode_to_vec(), "update".into(),
        ).unwrap();
        prop_assert_eq!(without_outcome, tokeira_kernel::UpdateProtocolBody::ResponseWithoutOutcome {
            update_id: "update".into(),
            meta_update_id: Some(message.id.clone()),
        });

        // Every other type of the package is named as Go names it.
        let unsupported = crate::grpc::translate::update_message_body("Request", &body.value, "update".into()).unwrap();
        prop_assert_eq!(unsupported, tokeira_kernel::UpdateProtocolBody::Unsupported {
            update_id: "update".into(), message: "Message type *update.Request not supported".into(),
        });

        // A rejection need not give a failure (update/validation.go:92-96 @ v1.32.0).
        let rejection = crate::grpc::translate::update_message_body(
            "Rejection", &update::Rejection::default().encode_to_vec(), "update".into(),
        ).unwrap();
        prop_assert_eq!(rejection, tokeira_kernel::UpdateProtocolBody::Rejected {
            update_id: "update".into(), has_request: false,
            failure: tokeira_proto::conversions::common::absent_failure_payload(),
        });

        // A reset's admitted event carries the request, and the accepted event
        // after it carries none.
        let reapplied = serialized(tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request: admitted, origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
        });
        let Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(reapplied)) = reapplied.attributes else {
            return Err(TestCaseError::fail("admitted attributes"));
        };
        prop_assert_eq!(reapplied.request.as_ref(), Some(&received));
        prop_assert_eq!(reapplied.origin, tokeira_proto::enums::UpdateAdmittedEventOrigin::Reapply as i32);
    }
}
