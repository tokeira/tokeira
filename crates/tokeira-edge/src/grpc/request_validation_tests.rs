//! The request checks of calls that start a workflow or name a run: v1.31.0's
//! texts, its limits, and the order in which it makes them
//! (`service/frontend/workflow_handler.go`, `service/frontend/validators.go`,
//! `service/frontend/errors.go @ v1.31.0`).

use super::*;
use crate::{
    grpc::{errors::proto_conversion_status, workflow_service::batch_translate_error_status},
    translate::batch::start_batch_request_to_edge,
};
use proptest::prelude::*;
use tokeira_proto::public::temporal::api::batch::v1 as proto_batch;
use workflowservice::start_batch_operation_request::Operation as BatchOperation;

type Start = workflowservice::StartWorkflowExecutionRequest;
type SignalWithStart = workflowservice::SignalWithStartWorkflowExecutionRequest;

const PARTIAL_OVERRIDE: &str =
    "error applying update_options: versioning_override doesn't support partial updates";
const PARTIAL_TIME_SKIPPING: &str =
    "error applying update_options: time_skipping_config doesn't support partial update";
const OVER_LIMIT: usize = MAX_ID_LENGTH_LIMIT + 1;

fn start() -> Start {
    Start {
        namespace: "default".into(),
        workflow_id: "workflow".into(),
        workflow_type: Some(proto_common::WorkflowType {
            name: "type".into(),
        }),
        task_queue: Some(normal_queue("queue")),
        ..Default::default()
    }
}

fn signal_with_start() -> SignalWithStart {
    SignalWithStart {
        namespace: "default".into(),
        workflow_id: "workflow".into(),
        signal_name: "signal".into(),
        workflow_type: Some(proto_common::WorkflowType {
            name: "type".into(),
        }),
        task_queue: Some(normal_queue("queue")),
        ..Default::default()
    }
}

fn normal_queue(name: &str) -> taskqueue_proto::TaskQueue {
    taskqueue_proto::TaskQueue {
        name: name.into(),
        ..Default::default()
    }
}

fn execution(workflow_id: &str, run_id: &str) -> proto_common::WorkflowExecution {
    proto_common::WorkflowExecution {
        workflow_id: workflow_id.into(),
        run_id: run_id.into(),
    }
}

fn seconds(seconds: i64) -> prost_types::Duration {
    prost_types::Duration { seconds, nanos: 0 }
}

fn oversized_input() -> proto_common::Payloads {
    proto_common::Payloads {
        payloads: vec![proto_common::Payload {
            data: vec![b'x'; 2 * 1024 * 1024 + 1],
            ..Default::default()
        }],
    }
}

/// Translate a signal-with-start and answer the fault of its signal's size,
/// which travels with the request, as the service does when no pinned
/// version stands before it.
fn signal_with_start_checked(
    request: SignalWithStart,
) -> Result<EdgeSignalWithStartWorkflowExecutionRequest, ProtoConversionError> {
    let translated = signal_with_start_request_to_edge(request)?;
    match translated.signal_refusal.clone() {
        Some(text) => Err(ProtoConversionError::InvalidArgument(text)),
        None => Ok(translated),
    }
}

fn refusal<T: std::fmt::Debug>(result: Result<T, ProtoConversionError>) -> String {
    match result {
        Err(ProtoConversionError::InvalidArgument(text)) => text,
        other => panic!("expected an InvalidArgument refusal, got {other:?}"),
    }
}

/// One faulty field of a request, and the refusal it earns on its own.
struct Fault<R> {
    name: &'static str,
    apply: fn(&mut R),
    text: &'static str,
}

const REJECT_DUPLICATE_WITH_TERMINATE_EXISTING: &str = "Invalid WorkflowIDReusePolicy: \
     WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with \
     WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING";

fn bad_retry_policy() -> proto_common::RetryPolicy {
    proto_common::RetryPolicy {
        backoff_coefficient: 0.5,
        ..Default::default()
    }
}

fn bad_link() -> proto_common::Link {
    proto_common::Link {
        variant: Some(proto_common::link::Variant::WorkflowEvent(
            proto_common::link::WorkflowEvent::default(),
        )),
    }
}

/// StartWorkflowExecution's checks in v1.31.0's order, the search attributes
/// left out: they are checked between the ID policies and the priority, by the
/// service (`prepareStartWorkflowRequest`,
/// service/frontend/workflow_handler.go:593-687 @ v1.31.0).
fn start_faults() -> Vec<Fault<Start>> {
    vec![
        Fault {
            name: "workflow ID",
            apply: |request| request.workflow_id.clear(),
            text: "WorkflowId is not set on request.",
        },
        Fault {
            name: "retry policy",
            apply: |request| request.retry_policy = Some(bad_retry_policy()),
            text: "BackoffCoefficient cannot be less than 1 on retry policy.",
        },
        Fault {
            name: "start delay",
            apply: |request| {
                if request.cron_schedule.is_empty() {
                    request.cron_schedule = "* * * * *".into();
                }
                // A zero delay counts: v1.31.0 tests the field's presence.
                request.workflow_start_delay = Some(seconds(0));
            },
            text: "CronSchedule and WorkflowStartDelay may not be used together.",
        },
        Fault {
            name: "cron schedule",
            apply: |request| request.cron_schedule = "not a schedule".into(),
            text: "invalid CronSchedule.",
        },
        Fault {
            name: "workflow type",
            apply: |request| request.workflow_type = None,
            text: "WorkflowType is not set on request.",
        },
        Fault {
            name: "task queue",
            apply: |request| request.task_queue = None,
            text: "taskQueue is not set",
        },
        Fault {
            name: "timeouts",
            apply: |request| request.workflow_run_timeout = Some(seconds(-1)),
            text: "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
        },
        Fault {
            name: "request ID",
            apply: |request| request.request_id = "r".repeat(OVER_LIMIT),
            text: "RequestId length exceeds limit.",
        },
        Fault {
            name: "ID policies",
            apply: |request| {
                request.workflow_id_reuse_policy =
                    enums::WorkflowIdReusePolicy::RejectDuplicate as i32;
                request.workflow_id_conflict_policy =
                    enums::WorkflowIdConflictPolicy::TerminateExisting as i32;
            },
            text: REJECT_DUPLICATE_WITH_TERMINATE_EXISTING,
        },
        Fault {
            name: "priority",
            apply: |request| {
                request.priority = Some(proto_common::Priority {
                    priority_key: -1,
                    ..Default::default()
                });
            },
            text: "priority key can't be negative",
        },
        Fault {
            name: "callbacks",
            apply: |request| {
                request.completion_callbacks =
                    vec![proto_common::Callback::default(); MAX_CALLBACKS_PER_EXECUTION + 1];
            },
            text: "cannot attach more than 2000 callbacks to an execution",
        },
        Fault {
            name: "links",
            apply: |request| request.links = vec![bad_link()],
            text: "workflow event link must not have an empty namespace field",
        },
        Fault {
            name: "input",
            apply: |request| request.input = Some(oversized_input()),
            text: "Blob data size exceeds limit.",
        },
    ]
}

/// SignalWithStartWorkflowExecution's checks in v1.32.0's order, the search
/// attributes left out as for a start: the cron schedule, then the request
/// validator's checks (service/frontend/workflow_handler.go:2345;
/// chasm/lib/workflow/validator.go:148-221 @ v1.32.0).
fn signal_with_start_faults() -> Vec<Fault<SignalWithStart>> {
    vec![
        Fault {
            name: "cron schedule",
            apply: |request| request.cron_schedule = "not a schedule".into(),
            text: "invalid CronSchedule.",
        },
        Fault {
            name: "workflow ID",
            apply: |request| request.workflow_id.clear(),
            text: "WorkflowId is not set on request.",
        },
        Fault {
            name: "signal name",
            apply: |request| request.signal_name.clear(),
            text: "signal not set",
        },
        Fault {
            name: "workflow type",
            apply: |request| request.workflow_type = None,
            text: "workflow type not set",
        },
        Fault {
            name: "task queue",
            apply: |request| request.task_queue = None,
            text: "taskQueue is not set",
        },
        Fault {
            name: "request ID",
            apply: |request| request.request_id = "r".repeat(OVER_LIMIT),
            text: "Request ID exceeds maximum allowed length (1001/1000)",
        },
        Fault {
            name: "timeouts",
            apply: |request| request.workflow_run_timeout = Some(seconds(-1)),
            text: "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
        },
        Fault {
            name: "retry policy",
            apply: |request| request.retry_policy = Some(bad_retry_policy()),
            text: "BackoffCoefficient cannot be less than 1 on retry policy.",
        },
        Fault {
            name: "start delay",
            apply: |request| {
                if request.cron_schedule.is_empty() {
                    request.cron_schedule = "* * * * *".into();
                }
                request.workflow_start_delay = Some(seconds(0));
            },
            text: "CronSchedule and WorkflowStartDelay may not be used together.",
        },
        Fault {
            name: "ID policies",
            apply: |request| {
                request.workflow_id_reuse_policy =
                    enums::WorkflowIdReusePolicy::RejectDuplicate as i32;
                request.workflow_id_conflict_policy =
                    enums::WorkflowIdConflictPolicy::TerminateExisting as i32;
            },
            text: REJECT_DUPLICATE_WITH_TERMINATE_EXISTING,
        },
        Fault {
            name: "priority",
            apply: |request| {
                request.priority = Some(proto_common::Priority {
                    priority_key: -1,
                    ..Default::default()
                });
            },
            text: "priority key can't be negative",
        },
        Fault {
            name: "links",
            apply: |request| request.links = vec![bad_link()],
            text: "workflow event link must not have an empty namespace field",
        },
        Fault {
            name: "input",
            apply: |request| request.input = Some(oversized_input()),
            text: "Blob data size exceeds limit.",
        },
        Fault {
            name: "signal input",
            apply: |request| request.signal_input = Some(oversized_input()),
            text: "Blob data size exceeds limit.",
        },
    ]
}

/// Each fault alone earns its own text, and of two neighbouring faults the
/// earlier check answers.
fn assert_first_error_table<R, T: std::fmt::Debug>(
    valid: fn() -> R,
    faults: &[Fault<R>],
    translate: fn(R) -> Result<T, ProtoConversionError>,
) {
    assert!(translate(valid()).is_ok(), "the base request is valid");
    for fault in faults {
        let mut request = valid();
        (fault.apply)(&mut request);
        assert_eq!(refusal(translate(request)), fault.text, "{}", fault.name);
    }
    for pair in faults.windows(2) {
        let (first, second) = (&pair[0], &pair[1]);
        let mut request = valid();
        // The later fault is set first, so that a fault which needs a field
        // the other also sets (the cron schedule) keeps the other's value.
        (second.apply)(&mut request);
        (first.apply)(&mut request);
        assert_eq!(
            refusal(translate(request)),
            first.text,
            "{} before {}",
            first.name,
            second.name
        );
    }
}

#[test]
fn both_start_rpcs_preserve_workflow_cron_validation_status_and_text() {
    for (spec, code, text) in [
        (
            "0 0 * * * #comment",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule.",
        ),
        (
            "0 0 0 * * *",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule.",
        ),
        (
            "0 0 * * JAN",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule.",
        ),
        (
            "TZ=Unknown/Zone @daily",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule.",
        ),
        (
            "@every 9223372036854775808ns",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule.",
        ),
        (
            "CRON_TZ=UTC 0 0 31 FEB *",
            tonic::Code::InvalidArgument,
            "invalid CronSchedule, no time can be found to satisfy the schedule",
        ),
        (
            "TZ=UTC",
            tonic::Code::Internal,
            "runtime error: slice bounds out of range [:-1]",
        ),
    ] {
        let mut plain = start();
        plain.cron_schedule = spec.into();
        let mut signal = signal_with_start();
        signal.cron_schedule = spec.into();
        for error in [
            start_request_to_edge(plain).unwrap_err(),
            signal_with_start_request_to_edge(signal).unwrap_err(),
        ] {
            let status = proto_conversion_status(error);
            assert_eq!((status.code(), status.message()), (code, text), "{spec}");
        }
    }
}

#[test]
fn start_reports_the_first_fault_in_v1_31_0_order() {
    assert_first_error_table(start, &start_faults(), start_request_to_edge);
}

#[test]
fn signal_with_start_reports_the_first_fault_in_v1_32_0_order() {
    assert_first_error_table(
        signal_with_start,
        &signal_with_start_faults(),
        signal_with_start_checked,
    );
}

/// Signal-with-start has no FAIL conflict policy: the refusal names it and
/// comes after the ID policies' own check, which follows the start delay's;
/// the cron schedule is checked before all of them
/// (service/frontend/workflow_handler.go:2345;
/// chasm/lib/workflow/validator.go:193-206 @ v1.32.0).
#[test]
fn signal_with_start_refuses_the_fail_conflict_policy() {
    const TEXT: &str = "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not \
                        supported for this operation.";
    let mut request = signal_with_start();
    request.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::Fail as i32;
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request.clone())),
        TEXT
    );
    request.cron_schedule = "not a schedule".into();
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request.clone())),
        "invalid CronSchedule."
    );
    // The cron schedule answers before an absent workflow ID too.
    let mut first = request.clone();
    first.workflow_id.clear();
    assert_eq!(
        refusal(signal_with_start_request_to_edge(first)),
        "invalid CronSchedule."
    );
    request.cron_schedule = "* * * * *".into();
    request.workflow_start_delay = Some(seconds(1));
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request)),
        "CronSchedule and WorkflowStartDelay may not be used together."
    );
}

/// The limit counts bytes, and only a longer value is refused: 1,000 bytes
/// pass, 1,001 are refused, and 334 three-byte characters are 1,002 bytes.
#[test]
fn id_lengths_are_measured_in_bytes_and_refused_only_over_the_limit() {
    let at = "a".repeat(MAX_ID_LENGTH_LIMIT);
    let over = "a".repeat(OVER_LIMIT);
    let multi_byte = "\u{20ac}".repeat(334);
    assert_eq!(multi_byte.len(), 1002);
    assert_eq!(multi_byte.chars().count(), 334);

    // An over-long value is refused with `text`, or with `what`, its length in
    // bytes and the limit (chasm/lib/workflow/validator.go:58, 162, 170, 182
    // @ v1.32.0).
    #[derive(Clone, Copy)]
    enum Refusal {
        Text(&'static str),
        Measured(&'static str),
    }
    impl Refusal {
        fn of(self, value: &str) -> String {
            match self {
                Self::Text(text) => text.to_owned(),
                Self::Measured(what) => format!(
                    "{what} exceeds maximum allowed length ({}/{MAX_ID_LENGTH_LIMIT})",
                    value.len()
                ),
            }
        }
    }

    type Set<R> = fn(&mut R, &str);
    let start_fields: [(Set<Start>, Refusal); 4] = [
        (
            |request, value| request.workflow_id = value.into(),
            Refusal::Measured("WorkflowId"),
        ),
        (
            |request, value| {
                request.workflow_type = Some(proto_common::WorkflowType { name: value.into() });
            },
            Refusal::Text("WorkflowType length exceeds limit."),
        ),
        (
            |request, value| request.task_queue = Some(normal_queue(value)),
            Refusal::Text("taskQueue length exceeds limit"),
        ),
        (
            |request, value| request.request_id = value.into(),
            Refusal::Text("RequestId length exceeds limit."),
        ),
    ];
    for (set, expected) in start_fields {
        let mut request = start();
        set(&mut request, &at);
        assert!(start_request_to_edge(request).is_ok());
        for value in [&over, &multi_byte] {
            let mut request = start();
            set(&mut request, value);
            assert_eq!(refusal(start_request_to_edge(request)), expected.of(value));
        }
    }
    let mut request = start();
    request.workflow_id = over.clone();
    assert_eq!(
        refusal(start_request_to_edge(request)),
        "WorkflowId exceeds maximum allowed length (1001/1000)"
    );

    let signal_with_start_fields: [(Set<SignalWithStart>, Refusal); 5] = [
        (
            |request, value| request.workflow_id = value.into(),
            Refusal::Measured("WorkflowId"),
        ),
        (
            |request, value| request.signal_name = value.into(),
            Refusal::Measured("signal name"),
        ),
        (
            |request, value| {
                request.workflow_type = Some(proto_common::WorkflowType { name: value.into() });
            },
            Refusal::Measured("workflow type name"),
        ),
        (
            |request, value| request.task_queue = Some(normal_queue(value)),
            Refusal::Text("taskQueue length exceeds limit"),
        ),
        (
            |request, value| request.request_id = value.into(),
            Refusal::Measured("Request ID"),
        ),
    ];
    for (set, expected) in signal_with_start_fields {
        let mut request = signal_with_start();
        set(&mut request, &at);
        assert!(signal_with_start_request_to_edge(request).is_ok());
        for value in [&over, &multi_byte] {
            let mut request = signal_with_start();
            set(&mut request, value);
            assert_eq!(
                refusal(signal_with_start_request_to_edge(request)),
                expected.of(value)
            );
        }
    }
    let mut request = signal_with_start();
    request.signal_name = multi_byte.clone();
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request)),
        "signal name exceeds maximum allowed length (1002/1000)"
    );
}

/// `tqid.NormalizeAndValidateUserDefined`'s rules, in its order
/// (common/tqid/task_queue_validator.go:76-145;
/// common/primitives/task_queues.go:30-45 @ v1.31.0).
#[test]
fn a_starts_task_queue_is_checked_rule_by_rule() {
    let sticky = |name: &str, normal_name: &str| taskqueue_proto::TaskQueue {
        name: name.into(),
        kind: enums::TaskQueueKind::Sticky as i32,
        normal_name: normal_name.into(),
    };
    let long = "q".repeat(OVER_LIMIT);
    let long_reserved = format!("/_sys/{long}");
    let cases: Vec<(Option<taskqueue_proto::TaskQueue>, Result<(), &str>)> = vec![
        (None, Err("taskQueue is not set")),
        (Some(normal_queue("")), Err("missing task queue name")),
        // An empty name outranks a sticky queue's over-long normal name.
        (Some(sticky("", &long)), Err("missing task queue name")),
        (
            Some(normal_queue(&long)),
            Err("taskQueue length exceeds limit"),
        ),
        // The length outranks the reserved prefix.
        (
            Some(normal_queue(&long_reserved)),
            Err("taskQueue length exceeds limit"),
        ),
        (
            Some(normal_queue("/_sys/queue")),
            Err("task queue name cannot start with reserved prefix /_sys/"),
        ),
        // The name's prefix outranks the sticky queue's normal name.
        (
            Some(sticky("/_sys/queue", &long)),
            Err("task queue name cannot start with reserved prefix /_sys/"),
        ),
        (
            Some(sticky("sticky", &long)),
            Err("taskQueue length exceeds limit"),
        ),
        // A sticky queue's normal name gets the length check and no other.
        (Some(sticky("sticky", "/_sys/queue")), Ok(())),
        (Some(sticky("sticky", "")), Ok(())),
        // A normal queue's normal name is not looked at.
        (
            Some(taskqueue_proto::TaskQueue {
                normal_name: long.clone(),
                ..normal_queue("queue")
            }),
            Ok(()),
        ),
        // The internal per-namespace queue comes last.
        (
            Some(sticky("temporal-sys-per-ns-tq", &long)),
            Err("taskQueue length exceeds limit"),
        ),
        (
            Some(normal_queue("temporal-sys-per-ns-tq")),
            Err("cannot use internal per-namespace task queue:temporal-sys-per-ns-tq"),
        ),
        // Every name with the per-namespace prefix is reserved, and so is the
        // worker controller's queue, whose name lacks it
        // (common/primitives/task_queues.go:14-17, 45-49 @ v1.32.0).
        (
            Some(normal_queue("temporal-sys-per-ns-")),
            Err("cannot use internal per-namespace task queue:temporal-sys-per-ns-"),
        ),
        (
            Some(normal_queue("temporal-sys-per-ns-anything")),
            Err("cannot use internal per-namespace task queue:temporal-sys-per-ns-anything"),
        ),
        (
            Some(normal_queue("temporal-sys-worker-controller-per-ns-tq")),
            Err("cannot use internal per-namespace task queue:\
                 temporal-sys-worker-controller-per-ns-tq"),
        ),
        // Names that only resemble the reserved ones pass.
        (Some(normal_queue("temporal-sys-per-ns")), Ok(())),
        (Some(normal_queue("Temporal-Sys-Per-Ns-tq")), Ok(())),
        (Some(normal_queue("x-temporal-sys-per-ns-tq")), Ok(())),
        (
            Some(normal_queue("temporal-sys-worker-controller-per-ns-tq-2")),
            Ok(()),
        ),
        (Some(normal_queue(&"q".repeat(MAX_ID_LENGTH_LIMIT))), Ok(())),
    ];
    for (task_queue, expected) in cases {
        let mut request = start();
        request.task_queue = task_queue.clone();
        let mut signal = signal_with_start();
        signal.task_queue = task_queue.clone();
        match expected {
            Ok(()) => {
                assert!(start_request_to_edge(request).is_ok(), "{task_queue:?}");
                assert!(
                    signal_with_start_request_to_edge(signal).is_ok(),
                    "{task_queue:?}"
                );
            }
            Err(text) => {
                assert_eq!(refusal(start_request_to_edge(request)), text);
                assert_eq!(refusal(signal_with_start_request_to_edge(signal)), text);
            }
        }
    }
}

fn multi_operation(
    start: Start,
    update: workflowservice::UpdateWorkflowExecutionRequest,
) -> workflowservice::ExecuteMultiOperationRequest {
    use workflowservice::execute_multi_operation_request::{Operation, operation};
    workflowservice::ExecuteMultiOperationRequest {
        namespace: "default".into(),
        operations: vec![
            Operation {
                operation: Some(operation::Operation::StartWorkflow(start)),
            },
            Operation {
                operation: Some(operation::Operation::UpdateWorkflow(update)),
            },
        ],
        ..Default::default()
    }
}

fn update(workflow_id: &str) -> workflowservice::UpdateWorkflowExecutionRequest {
    use tokeira_proto::public::temporal::api::update::v1 as update;
    workflowservice::UpdateWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: Some(execution(workflow_id, "")),
        request: Some(update::Request {
            meta: Some(update::Meta {
                update_id: "update".into(),
                identity: "client".into(),
            }),
            input: Some(update::Input {
                header: None,
                name: "update".into(),
                args: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The start operation of ExecuteMultiOperation makes a start's frontend
/// checks: the same fault is that operation's error, and the update is aborted
/// (service/frontend/workflow_handler.go:758-831 @ v1.31.0). The input limit
/// is history's check, made only when the call starts a new run
/// (service/history/api/multioperation/api.go:186-236 @ v1.31.0), so its fault
/// travels with the converted request.
#[test]
fn the_multi_operation_start_makes_a_starts_checks() {
    for fault in start_faults() {
        let mut request = start();
        (fault.apply)(&mut request);
        let translated =
            multi_operation_request_to_edge(multi_operation(request, update("workflow")));
        if fault.name == "input" {
            assert_eq!(
                translated
                    .expect(fault.name)
                    .start_new_run_refusal
                    .as_deref(),
                Some(fault.text)
            );
            continue;
        }
        let error = translated.expect_err(fault.name);
        let MultiOperationRequestError::PerOperation { start, .. } = &error else {
            panic!("expected an operation's error, got {error:?}");
        };
        assert_eq!(
            start.as_ref().unwrap().to_string(),
            fault.text,
            "{}",
            fault.name
        );
        let status = multi_operation_request_error_to_status(error);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");
        let details = RpcStatus::decode(status.details()).unwrap();
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
        assert_eq!(
            failure.statuses[0].code,
            tonic::Code::InvalidArgument as i32
        );
        assert_eq!(failure.statuses[0].message, fault.text, "{}", fault.name);
        // The update is aborted beside every start fault. The two workflow
        // IDs are compared only when both operations converted, so a start
        // without one leaves the update aborted too
        // (workflow_handler.go:766-778 @ v1.31.0).
        assert_eq!(failure.statuses[1].code, tonic::Code::Aborted as i32);
        assert_eq!(failure.statuses[1].message, "Operation was aborted.");
    }
}

/// v1.31.0 converts each operation on its own and reports every fault side by
/// side (`convertToHistoryMultiOperationRequest`,
/// service/frontend/workflow_handler.go:754-791 @ v1.31.0). A start that sent
/// search attributes is settled by the service's check of them.
#[test]
fn a_multi_operation_reports_each_operations_fault() {
    let attributes = || {
        Some(proto_common::SearchAttributes {
            indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
        })
    };
    let mut no_meta = update("workflow");
    no_meta.request.as_mut().unwrap().meta = None;

    // Both operations at fault, each with its own error.
    let mut request = start();
    request.workflow_type = None;
    assert_eq!(
        multi_operation_request_to_edge(multi_operation(request, no_meta.clone())).unwrap_err(),
        MultiOperationRequestError::PerOperation {
            start: Some(invalid_argument("WorkflowType is not set on request.")),
            update: Some(UPDATE_META_NOT_SET.to_owned()),
        }
    );

    // A start fault with a different workflow ID on the update: aborted, not
    // the ID comparison.
    let mut request = start();
    request.workflow_type = None;
    assert_eq!(
        multi_operation_request_to_edge(multi_operation(request, update("another"))).unwrap_err(),
        MultiOperationRequestError::PerOperation {
            start: Some(invalid_argument("WorkflowType is not set on request.")),
            update: None,
        }
    );
    assert_eq!(
        multi_operation_request_to_edge(multi_operation(start(), update("another"))).unwrap_err(),
        MultiOperationRequestError::PerOperation {
            start: None,
            update: Some(MULTI_OP_WORKFLOW_ID_INCONSISTENT.to_owned()),
        }
    );

    // With search attributes on the start, the update's fault waits for the
    // service's check of them.
    let mut request = start();
    request.search_attributes = attributes();
    let unsettled =
        || multi_operation_request_to_edge(multi_operation(request.clone(), no_meta.clone()));
    match unsettled().unwrap_err() {
        MultiOperationRequestError::StartUnsettled {
            namespace,
            admission,
            update,
        } => {
            assert_eq!(namespace, "default");
            assert_eq!(admission.sent, attributes().unwrap());
            assert_eq!(admission.later_refusal, None);
            assert_eq!(
                update,
                MultiOperationUpdateRefusal::Request(UPDATE_META_NOT_SET.to_owned())
            );
        }
        other => panic!("expected an unsettled start, got {other:?}"),
    }
    assert_eq!(
        unsettled().unwrap_err().settle_start(None),
        MultiOperationRequestError::PerOperation {
            start: None,
            update: Some(UPDATE_META_NOT_SET.to_owned()),
        }
    );
    assert_eq!(
        unsettled()
            .unwrap_err()
            .settle_start(Some(invalid_argument("start fault"))),
        MultiOperationRequestError::PerOperation {
            start: Some(invalid_argument("start fault")),
            update: Some(UPDATE_META_NOT_SET.to_owned()),
        }
    );

    // The ID comparison stands only beside a clean start.
    let inconsistent =
        || multi_operation_request_to_edge(multi_operation(request.clone(), update("another")));
    assert!(matches!(
        inconsistent().unwrap_err(),
        MultiOperationRequestError::StartUnsettled {
            update: MultiOperationUpdateRefusal::WorkflowIdInconsistent,
            ..
        }
    ));
    assert_eq!(
        inconsistent().unwrap_err().settle_start(None),
        MultiOperationRequestError::PerOperation {
            start: None,
            update: Some(MULTI_OP_WORKFLOW_ID_INCONSISTENT.to_owned()),
        }
    );
    assert_eq!(
        inconsistent()
            .unwrap_err()
            .settle_start(Some(invalid_argument("start fault"))),
        MultiOperationRequestError::PerOperation {
            start: Some(invalid_argument("start fault")),
            update: None,
        }
    );
}

/// The versioning override is history's check, after the frontend's and after
/// the input and memo limits, so it waits behind the search attributes; on a
/// signal-with-start it precedes the signal input's limit
/// (service/history/api/startworkflow/api.go:133-142;
/// service/history/api/signalwithstartworkflow/api.go:68-77 @ v1.31.0).
#[test]
fn the_versioning_override_follows_the_search_attributes() {
    const OVERRIDE_FAULT: &str = "must provide version if override is pinned.";
    let bad_override = || {
        Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version: None,
                },
            )),
            ..Default::default()
        })
    };
    let bad_eager_options = || {
        Some(deployment_proto::WorkerDeploymentOptions {
            worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
            ..Default::default()
        })
    };
    let attributes = || {
        Some(proto_common::SearchAttributes {
            indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
        })
    };

    // Without search attributes the faults are refused at once, in order.
    let mut request = start();
    request.versioning_override = bad_override();
    request.eager_worker_deployment_options = bad_eager_options();
    assert_eq!(
        refusal(start_request_to_edge(request.clone())),
        OVERRIDE_FAULT
    );
    request.input = Some(oversized_input());
    assert_eq!(
        refusal(start_request_to_edge(request.clone())),
        "Blob data size exceeds limit."
    );
    request.input = None;
    request.versioning_override = None;
    assert!(
        start_request_to_edge(request.clone())
            .unwrap()
            .own_refusal
            .is_none()
    );
    request.search_attributes = attributes();
    let translated = start_request_to_edge(request.clone()).unwrap();
    assert!(translated.own_refusal.is_none());
    assert_eq!(
        translated.search_attribute_admission.unwrap().later_refusal,
        None
    );
    request.versioning_override = bad_override();
    let admission = start_request_to_edge(request)
        .expect("the override's fault waits")
        .search_attribute_admission
        .unwrap();
    assert_eq!(admission.later_refusal.unwrap().to_string(), OVERRIDE_FAULT);

    let mut request = signal_with_start();
    request.versioning_override = bad_override();
    request.signal_input = Some(oversized_input());
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request.clone())),
        OVERRIDE_FAULT
    );
    request.input = Some(oversized_input());
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request.clone())),
        "Blob data size exceeds limit."
    );
    request.input = None;
    request.signal_input = None;
    request.search_attributes = attributes();
    let admission = signal_with_start_request_to_edge(request)
        .expect("the override's fault waits")
        .search_attribute_admission
        .unwrap();
    assert_eq!(admission.later_refusal.unwrap().to_string(), OVERRIDE_FAULT);
}

/// The on-conflict options' one refusal, between the ID policies and the
/// search attributes (`validateOnConflictOptions`,
/// service/frontend/workflow_handler.go:652-654, 6200-6208 @ v1.31.0).
#[test]
fn on_conflict_options_require_the_request_id_for_callbacks() {
    const TEXT: &str = "attaching request ID is required for attaching completion callbacks";
    let options = |attach_request_id| {
        Some(workflow::OnConflictOptions {
            attach_request_id,
            attach_completion_callbacks: true,
            attach_links: false,
        })
    };
    let mut request = start();
    request.on_conflict_options = options(false);
    // Ahead of the search attributes and of everything after them.
    request.search_attributes = Some(proto_common::SearchAttributes {
        indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
    });
    request.input = Some(oversized_input());
    assert_eq!(refusal(start_request_to_edge(request.clone())), TEXT);
    // Behind the ID policies.
    request.workflow_id_reuse_policy = enums::WorkflowIdReusePolicy::RejectDuplicate as i32;
    request.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::TerminateExisting as i32;
    assert_eq!(
        refusal(start_request_to_edge(request)),
        REJECT_DUPLICATE_WITH_TERMINATE_EXISTING
    );

    let mut request = start();
    request.on_conflict_options = options(true);
    assert!(start_request_to_edge(request).is_ok());
}

/// With search attributes on the request, a fault among the checks v1.31.0
/// makes after them is carried for the service to report after them; one
/// among the earlier checks is still refused at once.
#[test]
fn faults_after_the_search_attributes_wait_behind_them() {
    let attributes = || {
        Some(proto_common::SearchAttributes {
            indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
        })
    };
    let later = ["priority", "callbacks", "links", "input", "signal input"];

    for fault in start_faults() {
        let mut request = start();
        request.search_attributes = attributes();
        (fault.apply)(&mut request);
        let translated = start_request_to_edge(request);
        if later.contains(&fault.name) {
            let admission = translated
                .expect(fault.name)
                .search_attribute_admission
                .expect("search attributes carried as sent");
            assert_eq!(admission.sent, attributes().unwrap());
            assert_eq!(admission.later_refusal.unwrap().to_string(), fault.text);
        } else {
            assert_eq!(refusal(translated), fault.text, "{}", fault.name);
        }
    }
    for fault in signal_with_start_faults() {
        let mut request = signal_with_start();
        request.search_attributes = attributes();
        (fault.apply)(&mut request);
        let translated = signal_with_start_request_to_edge(request);
        if fault.name == "signal input" {
            // The signal's fault travels on its own: the service answers it
            // after the override's pinned version.
            let translated = translated.expect(fault.name);
            assert_eq!(translated.signal_refusal.as_deref(), Some(fault.text));
            assert_eq!(
                translated
                    .search_attribute_admission
                    .expect("search attributes carried as sent")
                    .later_refusal,
                None
            );
        } else if later.contains(&fault.name) {
            let admission = translated
                .expect(fault.name)
                .search_attribute_admission
                .expect("search attributes carried as sent");
            assert_eq!(admission.later_refusal.unwrap().to_string(), fault.text);
        } else {
            assert_eq!(refusal(translated), fault.text, "{}", fault.name);
        }
    }

    // An empty map has nothing to check, so nothing waits.
    let mut request = start();
    request.search_attributes = Some(proto_common::SearchAttributes::default());
    request.input = Some(oversized_input());
    assert_eq!(
        refusal(start_request_to_edge(request)),
        "Blob data size exceeds limit."
    );

    // A valid request carries its search attributes and no refusal.
    let mut request = start();
    request.search_attributes = attributes();
    let admission = start_request_to_edge(request)
        .unwrap()
        .search_attribute_admission
        .unwrap();
    assert_eq!(admission.later_refusal, None);

    // The multi-operation start's own prohibitions follow all of a start's
    // checks, so they wait too.
    let mut request = start();
    request.search_attributes = attributes();
    request.request_eager_execution = true;
    let translated =
        multi_operation_request_to_edge(multi_operation(request, update("workflow"))).unwrap();
    assert_eq!(
        translated
            .start
            .search_attribute_admission
            .unwrap()
            .later_refusal
            .unwrap()
            .to_string(),
        MULTI_OP_START_EAGER
    );
    let mut request = start();
    request.request_eager_execution = true;
    assert_eq!(
        multi_operation_request_to_edge(multi_operation(request, update("workflow"))).unwrap_err(),
        MultiOperationRequestError::PerOperation {
            start: Some(invalid_argument(MULTI_OP_START_EAGER)),
            update: None,
        }
    );
}

/// ExecuteMultiOperation's frontend checks come before history's. The three
/// prohibitions close the frontend's conversion of the start
/// (service/frontend/workflow_handler.go:803-819 @ v1.31.0); the input and
/// memo limits and the versioning override are history's
/// (service/history/api/create_workflow_util.go:212-316,
/// service/history/api/startworkflow/api.go:133-142 @ v1.31.0), which checks
/// the start only when the call starts a new run
/// (service/history/api/multioperation/api.go:186-236, 360-368 @ v1.31.0).
#[test]
fn a_multi_operation_makes_the_frontend_checks_before_historys() {
    let attributes = || {
        Some(proto_common::SearchAttributes {
            indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
        })
    };
    let prohibitions: [(fn(&mut Start), &str); 3] = [
        (
            |request| request.cron_schedule = "* * * * *".into(),
            MULTI_OP_START_CRON,
        ),
        (
            |request| request.request_eager_execution = true,
            MULTI_OP_START_EAGER,
        ),
        (
            |request| request.workflow_start_delay = Some(seconds(1)),
            MULTI_OP_START_DELAY,
        ),
    ];
    let history_faults: [fn(&mut Start); 2] = [
        |request| request.input = Some(oversized_input()),
        |request| {
            request.versioning_override = Some(workflow::VersioningOverride {
                r#override: Some(workflow::versioning_override::Override::Pinned(
                    workflow::versioning_override::PinnedOverride {
                        behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned
                            as i32,
                        version: None,
                    },
                )),
                ..Default::default()
            });
        },
    ];

    // A prohibition is reported ahead of a fault of history's.
    for (prohibit, text) in prohibitions {
        for history_fault in history_faults {
            let mut request = start();
            history_fault(&mut request);
            prohibit(&mut request);
            assert_eq!(
                multi_operation_request_to_edge(multi_operation(
                    request.clone(),
                    update("workflow")
                ))
                .unwrap_err(),
                MultiOperationRequestError::PerOperation {
                    start: Some(invalid_argument(text)),
                    update: None,
                },
                "{text}"
            );
            // Behind search attributes the prohibition is the fault that
            // waits, and history's still travels with the request.
            request.search_attributes = attributes();
            let translated =
                multi_operation_request_to_edge(multi_operation(request, update("workflow")))
                    .unwrap();
            assert_eq!(
                translated
                    .start
                    .search_attribute_admission
                    .unwrap()
                    .later_refusal
                    .unwrap()
                    .to_string(),
                text
            );
            assert!(translated.start_new_run_refusal.is_some());
        }
    }

    // A start whose only fault is history's converts: the fault is the
    // refusal of a new run, and nothing waits behind the search attributes.
    let mut no_meta = update("workflow");
    no_meta.request.as_mut().unwrap().meta = None;
    for history_fault in history_faults {
        let mut request = start();
        history_fault(&mut request);
        let translated =
            multi_operation_request_to_edge(multi_operation(request.clone(), update("workflow")))
                .unwrap();
        assert!(translated.start_new_run_refusal.is_some());

        // Beside a frontend fault of the update's, that start is aborted:
        // history never sees the call.
        assert_eq!(
            multi_operation_request_to_edge(multi_operation(request.clone(), no_meta.clone()))
                .unwrap_err(),
            MultiOperationRequestError::PerOperation {
                start: None,
                update: Some(UPDATE_META_NOT_SET.to_owned()),
            }
        );
        let status = multi_operation_request_error_to_status(
            multi_operation_request_to_edge(multi_operation(request.clone(), no_meta.clone()))
                .unwrap_err(),
        );
        let details = RpcStatus::decode(status.details()).unwrap();
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            details.details[0].value.as_slice(),
        )
        .unwrap();
        assert_eq!(failure.statuses[0].code, tonic::Code::Aborted as i32);
        assert_eq!(failure.statuses[0].message, "Operation was aborted.");
        assert_eq!(failure.statuses[1].message, UPDATE_META_NOT_SET);

        // The same with search attributes, once the service has passed them.
        request.search_attributes = attributes();
        let translated =
            multi_operation_request_to_edge(multi_operation(request.clone(), update("workflow")))
                .unwrap();
        assert_eq!(
            translated
                .start
                .search_attribute_admission
                .unwrap()
                .later_refusal,
            None
        );
        assert!(translated.start_new_run_refusal.is_some());
        assert_eq!(
            multi_operation_request_to_edge(multi_operation(request, no_meta.clone()))
                .unwrap_err()
                .settle_start(None),
            MultiOperationRequestError::PerOperation {
                start: None,
                update: Some(UPDATE_META_NOT_SET.to_owned()),
            }
        );
    }

    // The input limit is reported ahead of the override, as history checks
    // them.
    let mut request = start();
    for history_fault in history_faults {
        history_fault(&mut request);
    }
    assert_eq!(
        multi_operation_request_to_edge(multi_operation(request, update("workflow")))
            .unwrap()
            .start_new_run_refusal
            .as_deref(),
        Some("Blob data size exceeds limit.")
    );
}

/// Tokeira's own refusals of a multi-operation start travel with the
/// converted request, beside history's fault: they apply only where the call
/// is about to start a run, which the runtime decides. Translation reports
/// only the frontend's fault.
#[test]
fn a_multi_operation_carries_tokeiras_own_start_refusals() {
    let own_faults: [fn(&mut Start); 2] = [
        |request| request.continued_failure = Some(Default::default()),
        |request| request.last_completion_result = Some(Default::default()),
    ];
    for own_fault in own_faults {
        let mut request = start();
        own_fault(&mut request);
        // The text is the one a start on its own carries.
        let text = start_request_to_edge(request.clone())
            .expect("a start on its own carries the refusal")
            .own_refusal
            .expect("the refusal");

        let translated =
            multi_operation_request_to_edge(multi_operation(request.clone(), update("workflow")))
                .unwrap();
        assert_eq!(translated.start_own_refusal.as_deref(), Some(text.as_str()));
        assert_eq!(translated.start_new_run_refusal, None);

        // Beside history's fault, each is carried.
        let mut both = request.clone();
        both.input = Some(oversized_input());
        let translated =
            multi_operation_request_to_edge(multi_operation(both, update("workflow"))).unwrap();
        assert_eq!(translated.start_own_refusal.as_deref(), Some(text.as_str()));
        assert_eq!(
            translated.start_new_run_refusal.as_deref(),
            Some("Blob data size exceeds limit.")
        );

        // Nothing of it waits behind the search attributes.
        let mut with_attributes = request.clone();
        with_attributes.search_attributes = Some(proto_common::SearchAttributes {
            indexed_fields: [("CustomKey".to_owned(), proto_common::Payload::default())].into(),
        });
        let translated =
            multi_operation_request_to_edge(multi_operation(with_attributes, update("workflow")))
                .unwrap();
        assert_eq!(
            translated
                .start
                .search_attribute_admission
                .unwrap()
                .later_refusal,
            None
        );
        assert_eq!(translated.start_own_refusal.as_deref(), Some(text.as_str()));

        // A frontend fault is the operation's error at once.
        let mut frontend = request.clone();
        frontend.priority = Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        });
        assert_eq!(
            multi_operation_request_to_edge(multi_operation(frontend, update("workflow")))
                .unwrap_err(),
            MultiOperationRequestError::PerOperation {
                start: Some(invalid_argument("priority key can't be negative")),
                update: None,
            }
        );

        // Beside a frontend fault of the update's the start is aborted.
        let mut no_meta = update("workflow");
        no_meta.request.as_mut().unwrap().meta = None;
        assert_eq!(
            multi_operation_request_to_edge(multi_operation(request, no_meta)).unwrap_err(),
            MultiOperationRequestError::PerOperation {
                start: None,
                update: Some(UPDATE_META_NOT_SET.to_owned()),
            }
        );
    }
}

// ── Calls that name a run ──

const EXECUTION_NOT_SET: &str = "Execution is not set on request.";
const WORKFLOW_ID_NOT_SET: &str = "WorkflowId is not set on request.";
const INVALID_RUN_ID: &str = "Invalid RunId.";
const RUN_ID: &str = "0198c1a4-7c3e-7d2a-9c1b-5e6f7a8b9c0d";

/// `validateExecution`'s three refusals, in its order, and what it accepts
/// (service/frontend/validators.go:15-28 @ v1.31.0).
fn assert_execution_table<T: std::fmt::Debug>(
    call: &str,
    translate: impl Fn(Option<proto_common::WorkflowExecution>) -> Result<T, ProtoConversionError>,
) {
    assert_eq!(refusal(translate(None)), EXECUTION_NOT_SET, "{call}");
    assert_eq!(
        refusal(translate(Some(execution("", "")))),
        WORKFLOW_ID_NOT_SET,
        "{call}"
    );
    // The workflow ID is checked before the run ID.
    assert_eq!(
        refusal(translate(Some(execution("", "not-a-run-id")))),
        WORKFLOW_ID_NOT_SET,
        "{call}"
    );
    assert_eq!(
        refusal(translate(Some(execution("workflow", "not-a-run-id")))),
        INVALID_RUN_ID,
        "{call}"
    );
    for (workflow_id, expected) in [
        ("", WORKFLOW_ID_NOT_SET),
        ("workflow", INVALID_RUN_ID),
        ("w\0", INVALID_RUN_ID),
    ] {
        assert_eq!(
            refusal(translate(Some(execution(workflow_id, "r\0")))),
            expected,
            "{call}"
        );
    }
    assert!(translate(Some(execution("workflow", ""))).is_ok(), "{call}");
    assert!(
        translate(Some(execution("workflow", RUN_ID))).is_ok(),
        "{call}"
    );
    // The frontend validates with google/uuid, which takes these forms too
    // (service/frontend/validators.go:22-26 @ v1.32.0).
    for run_id in [
        format!("URN:UUID:{}", RUN_ID.to_uppercase()),
        format!("{{{RUN_ID}}}"),
        RUN_ID.replace('-', ""),
    ] {
        assert!(
            translate(Some(execution("workflow", &run_id))).is_ok(),
            "{call} {run_id}"
        );
    }
    assert_eq!(
        refusal(translate(Some(execution(
            "workflow",
            &format!("[{RUN_ID}]")
        )))),
        INVALID_RUN_ID,
        "{call}"
    );
    // No length is checked here.
    assert!(
        translate(Some(execution(&"w".repeat(OVER_LIMIT), ""))).is_ok(),
        "{call}"
    );
}

#[test]
fn calls_that_name_a_run_check_the_execution_first() {
    assert_execution_table("RequestCancelWorkflowExecution", |workflow_execution| {
        cancel_request_to_edge(workflowservice::RequestCancelWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution,
            ..Default::default()
        })
    });
    assert_execution_table("TerminateWorkflowExecution", |workflow_execution| {
        terminate_request_to_edge(workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution,
            ..Default::default()
        })
    });
    assert_execution_table("DeleteWorkflowExecution", |workflow_execution| {
        delete_request_to_edge(workflowservice::DeleteWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution,
        })
    });
    assert_execution_table("GetWorkflowExecutionHistory", |execution| {
        get_history_request_to_edge(workflowservice::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution,
            ..Default::default()
        })
    });
    assert_execution_table("GetWorkflowExecutionHistoryReverse", |execution| {
        get_history_reverse_request_to_edge(
            workflowservice::GetWorkflowExecutionHistoryReverseRequest {
                namespace: "default".into(),
                execution,
                ..Default::default()
            },
        )
    });
    assert_execution_table("DescribeWorkflowExecution", |execution| {
        describe_request_to_edge(workflowservice::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution,
        })
    });
    assert_execution_table("ResetStickyTaskQueue", |execution| {
        execution_to_edge(execution.as_ref())
    });
}

// A run ID in any form google/uuid validates names the run in the standard
// form, which is how Tokeira stores it.
#[test]
fn an_execution_run_id_reads_back_in_the_standard_form() {
    for run_id in [
        format!("URN:UUID:{}", RUN_ID.to_uppercase()),
        format!("{{{RUN_ID}}}"),
        RUN_ID.replace('-', ""),
    ] {
        assert_eq!(
            execution_to_edge(Some(&execution("workflow", &run_id))).unwrap(),
            ("workflow".to_owned(), Some(RUN_ID.to_owned())),
            "{run_id}"
        );
    }
}

/// SignalWorkflowExecution: the execution, the signal name, the request ID,
/// then the links (service/frontend/workflow_handler.go:2205-2264 @ v1.31.0).
#[test]
fn signal_checks_the_execution_then_the_name_the_request_id_and_the_links() {
    let signal = |workflow_execution| workflowservice::SignalWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution,
        signal_name: "signal".into(),
        ..Default::default()
    };
    assert_execution_table("SignalWorkflowExecution", |workflow_execution| {
        signal_request_to_edge(signal(workflow_execution))
    });

    let valid = || signal(Some(execution("workflow", "")));
    let mut request = signal(Some(execution("workflow", "not-a-run-id")));
    request.signal_name.clear();
    assert_eq!(refusal(signal_request_to_edge(request)), INVALID_RUN_ID);

    let mut request = valid();
    request.signal_name.clear();
    request.request_id = "r".repeat(OVER_LIMIT);
    assert_eq!(
        refusal(signal_request_to_edge(request)),
        "SignalName is not set on request."
    );
    let mut request = valid();
    request.signal_name = "s".repeat(OVER_LIMIT);
    request.request_id = "r".repeat(OVER_LIMIT);
    assert_eq!(
        refusal(signal_request_to_edge(request)),
        "SignalName length exceeds limit."
    );
    let mut request = valid();
    request.request_id = "r".repeat(OVER_LIMIT);
    request.links = vec![bad_link()];
    assert_eq!(
        refusal(signal_request_to_edge(request)),
        "RequestId length exceeds limit."
    );
    let mut request = valid();
    request.links = vec![bad_link()];
    assert_eq!(
        refusal(signal_request_to_edge(request)),
        "workflow event link must not have an empty namespace field"
    );
    let mut request = valid();
    request.signal_name = "s".repeat(MAX_ID_LENGTH_LIMIT);
    request.request_id = "r".repeat(MAX_ID_LENGTH_LIMIT);
    assert!(signal_request_to_edge(request).is_ok());
    let mut request = valid();
    request.signal_name = "\u{20ac}".repeat(334);
    assert_eq!(
        refusal(signal_request_to_edge(request)),
        "SignalName length exceeds limit."
    );
}

/// QueryWorkflow: the execution, then the query
/// (service/frontend/workflow_handler.go:3123-3140 @ v1.31.0).
#[test]
fn query_checks_the_execution_then_the_query() {
    let query = |execution, with_query: bool| workflowservice::QueryWorkflowRequest {
        namespace: "default".into(),
        execution,
        query: with_query.then(
            || tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                query_type: "query".into(),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    assert_execution_table("QueryWorkflow", |execution| {
        query_request_to_edge(query(execution, true))
    });
    assert_eq!(
        refusal(query_request_to_edge(query(None, false))),
        EXECUTION_NOT_SET
    );
    assert_eq!(
        refusal(query_request_to_edge(query(
            Some(execution("workflow", "not-a-run-id")),
            false
        ))),
        INVALID_RUN_ID
    );
    assert_eq!(
        refusal(query_request_to_edge(query(
            Some(execution("workflow", "")),
            false
        ))),
        "WorkflowQuery is not set on request."
    );
}

/// UpdateWorkflowExecution: the execution, then the update ID's length
/// (`prepareUpdateWorkflowRequest`,
/// service/frontend/workflow_handler.go:5236-5287 @ v1.31.0).
#[test]
fn update_checks_the_execution_then_the_update_id() {
    let request = |workflow_execution, update_id: &str| {
        let mut request = update("workflow");
        request.workflow_execution = workflow_execution;
        request
            .request
            .as_mut()
            .unwrap()
            .meta
            .as_mut()
            .unwrap()
            .update_id = update_id.into();
        request
    };
    assert_execution_table("UpdateWorkflowExecution", |workflow_execution| {
        update_request_to_edge(request(workflow_execution, "update"))
    });
    let long = "u".repeat(OVER_LIMIT);
    assert_eq!(
        refusal(update_request_to_edge(request(
            Some(execution("workflow", "not-a-run-id")),
            &long
        ))),
        INVALID_RUN_ID
    );
    assert_eq!(
        refusal(update_request_to_edge(request(
            Some(execution("workflow", "")),
            &long
        ))),
        "UpdateId length exceeds limit."
    );
    assert!(
        update_request_to_edge(request(
            Some(execution("workflow", "")),
            &"u".repeat(MAX_ID_LENGTH_LIMIT)
        ))
        .is_ok()
    );
}

/// UpdateWorkflowExecution after the execution: the meta, the update ID's
/// length, the input, then the update's name; an empty update ID is accepted
/// (`prepareUpdateWorkflowRequest`,
/// service/frontend/workflow_handler.go:5247-5265; errors.go:85-88 @ v1.31.0).
#[test]
fn update_checks_the_meta_the_input_and_the_name_in_order() {
    let long = "u".repeat(OVER_LIMIT);

    let mut request = update("workflow");
    request.request = None;
    assert_eq!(
        refusal(update_request_to_edge(request)),
        UPDATE_META_NOT_SET
    );

    // The execution outranks the meta.
    let mut request = update("");
    request.request.as_mut().unwrap().meta = None;
    assert_eq!(
        refusal(update_request_to_edge(request)),
        WORKFLOW_ID_NOT_SET
    );

    let mut request = update("workflow");
    request.request.as_mut().unwrap().meta = None;
    request.request.as_mut().unwrap().input = None;
    assert_eq!(
        refusal(update_request_to_edge(request)),
        UPDATE_META_NOT_SET
    );

    let mut request = update("workflow");
    request
        .request
        .as_mut()
        .unwrap()
        .meta
        .as_mut()
        .unwrap()
        .update_id = long;
    request.request.as_mut().unwrap().input = None;
    assert_eq!(
        refusal(update_request_to_edge(request)),
        "UpdateId length exceeds limit."
    );

    let mut request = update("workflow");
    request.request.as_mut().unwrap().input = None;
    assert_eq!(
        refusal(update_request_to_edge(request)),
        UPDATE_INPUT_NOT_SET
    );

    let mut request = update("workflow");
    request
        .request
        .as_mut()
        .unwrap()
        .input
        .as_mut()
        .unwrap()
        .name
        .clear();
    assert_eq!(
        refusal(update_request_to_edge(request)),
        UPDATE_NAME_NOT_SET
    );

    let mut request = update("workflow");
    request
        .request
        .as_mut()
        .unwrap()
        .meta
        .as_mut()
        .unwrap()
        .update_id
        .clear();
    let translated = update_request_to_edge(request).expect("an empty update ID is accepted");
    assert_eq!(translated.update_id, "");
    assert_eq!(translated.update_name, "update");
}

/// The update operation of ExecuteMultiOperation: the execution, the meta,
/// the update ID's length, the input and its name, then the operation's own
/// run ID prohibition (service/frontend/workflow_handler.go:832-856,
/// 5236-5287 @ v1.31.0).
#[test]
fn the_multi_operation_update_checks_the_execution_first() {
    let update_error = |request: workflowservice::UpdateWorkflowExecutionRequest| {
        match multi_operation_request_to_edge(multi_operation(start(), request)).unwrap_err() {
            MultiOperationRequestError::PerOperation {
                start: None,
                update: Some(text),
            } => text,
            other => panic!("expected the update operation's error, got {other:?}"),
        }
    };
    let mut request = update("workflow");
    request.workflow_execution = None;
    request.request.as_mut().unwrap().meta = None;
    assert_eq!(update_error(request), EXECUTION_NOT_SET);

    let mut request = update("");
    request.request.as_mut().unwrap().meta = None;
    assert_eq!(update_error(request), WORKFLOW_ID_NOT_SET);

    // A malformed run ID is the execution's fault, ahead of the meta; a
    // well-formed one is the operation's own prohibition, after the input.
    let mut request = update("workflow");
    request.workflow_execution = Some(execution("workflow", "not-a-run-id"));
    request.request.as_mut().unwrap().meta = None;
    assert_eq!(update_error(request), INVALID_RUN_ID);

    let mut request = update("workflow");
    request.request.as_mut().unwrap().meta = None;
    request.request.as_mut().unwrap().input = None;
    assert_eq!(update_error(request), UPDATE_META_NOT_SET);

    let mut request = update("workflow");
    request
        .request
        .as_mut()
        .unwrap()
        .meta
        .as_mut()
        .unwrap()
        .update_id = "u".repeat(OVER_LIMIT);
    request.request.as_mut().unwrap().input = None;
    assert_eq!(update_error(request), "UpdateId length exceeds limit.");

    let mut request = update("workflow");
    request.workflow_execution = Some(execution("workflow", RUN_ID));
    request.request.as_mut().unwrap().input = None;
    assert_eq!(update_error(request), UPDATE_INPUT_NOT_SET);

    let mut request = update("workflow");
    request.workflow_execution = Some(execution("workflow", RUN_ID));
    assert_eq!(update_error(request), MULTI_OP_UPDATE_RUN_ID);
}

/// ResetWorkflowExecution: the request ID, set and within the limit, then the
/// execution (service/frontend/workflow_handler.go:2382-2400 @ v1.31.0).
#[test]
fn reset_checks_the_request_id_then_the_execution() {
    let reset =
        |request_id: &str, workflow_execution| workflowservice::ResetWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution,
            request_id: request_id.into(),
            workflow_task_finish_event_id: 4,
            ..Default::default()
        };
    assert_eq!(
        refusal(reset_request_to_edge(reset("", None))),
        "RequestId is not set on request."
    );
    assert_eq!(
        refusal(reset_request_to_edge(reset(&"r".repeat(OVER_LIMIT), None))),
        "RequestId length exceeds limit."
    );
    assert_execution_table("ResetWorkflowExecution", |workflow_execution| {
        reset_request_to_edge(reset(&"r".repeat(MAX_ID_LENGTH_LIMIT), workflow_execution))
    });
}

/// UpdateWorkflowExecutionOptions: the workflow ID, an absent execution
/// included, then the mask, then the options. The run ID's form is left to
/// history, and a mask that is present and empty is accepted
/// (service/frontend/workflow_handler.go:6805-6817 @ v1.31.0).
#[test]
fn update_workflow_execution_options_checks_the_workflow_id_the_mask_then_the_options() {
    let request = |workflow_execution, mask: bool, options: bool| {
        workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "default".into(),
            workflow_execution,
            update_mask: mask.then(prost_types::FieldMask::default),
            workflow_execution_options: options.then(workflow::WorkflowExecutionOptions::default),
            ..Default::default()
        }
    };
    for missing in [None, Some(execution("", "")), Some(execution("", RUN_ID))] {
        assert_eq!(
            refusal(update_workflow_execution_options_request_to_edge(request(
                missing, false, false
            ))),
            WORKFLOW_ID_NOT_SET
        );
    }
    let target = || Some(execution("workflow", ""));
    for (mask, options, text) in [
        (false, false, "UpdateMask is required"),
        (false, true, "UpdateMask is required"),
        (true, false, "WorkflowExecutionOptions is required"),
    ] {
        assert_eq!(
            refusal(update_workflow_execution_options_request_to_edge(request(
                target(),
                mask,
                options
            ))),
            text
        );
    }
    // An absent field outranks a fault in the other: bad mask paths and a bad
    // priority are checked after both.
    let mut bad_paths = request(target(), true, false);
    bad_paths.update_mask = Some(prost_types::FieldMask {
        paths: vec!["no_such_field".into()],
    });
    assert_eq!(
        refusal(update_workflow_execution_options_request_to_edge(bad_paths)),
        "WorkflowExecutionOptions is required"
    );
    let mut bad_priority = request(target(), false, true);
    bad_priority.workflow_execution_options = Some(workflow::WorkflowExecutionOptions {
        priority: Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(
        refusal(update_workflow_execution_options_request_to_edge(
            bad_priority
        )),
        "UpdateMask is required"
    );

    let blank = update_workflow_execution_options_request_to_edge(request(
        Some(execution("  ", "")),
        true,
        true,
    ))
    .expect("an ID of spaces is an ID");
    assert_eq!(blank.workflow_id, "  ");
    assert!(
        update_workflow_execution_options_request_to_edge(request(
            Some(execution("workflow", "not-a-run-id")),
            true,
            true
        ))
        .is_ok()
    );
}

fn options_request(
    options: workflow::WorkflowExecutionOptions,
    paths: &[&str],
) -> workflowservice::UpdateWorkflowExecutionOptionsRequest {
    workflowservice::UpdateWorkflowExecutionOptionsRequest {
        namespace: "default".into(),
        workflow_execution: Some(execution("workflow", "")),
        update_mask: Some(prost_types::FieldMask {
            paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        }),
        workflow_execution_options: Some(options),
        ..Default::default()
    }
}

fn time_skipping_config() -> impl Strategy<Value = Option<proto_common::TimeSkippingConfig>> {
    prop_oneof![
        Just(None),
        Just(Some(Default::default())),
        (any::<bool>(), any::<bool>(), any::<i32>(), any::<bool>()).prop_map(
            |(enabled, disable_propagation, max_session_skip_count, forward)| {
                Some(proto_common::TimeSkippingConfig {
                    enabled,
                    disable_propagation,
                    max_session_skip_count,
                    fast_forward_config: forward.then(Default::default),
                })
            }
        ),
    ]
}

fn post_options(
    options: workflow::WorkflowExecutionOptions,
    path: &str,
) -> workflow::PostResetOperation {
    workflow::PostResetOperation {
        variant: Some(
            workflow::post_reset_operation::Variant::UpdateWorkflowOptions(
                workflow::post_reset_operation::UpdateWorkflowOptions {
                    workflow_execution_options: Some(options),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec![path.into()],
                    }),
                },
            ),
        ),
    }
}

fn time_skipping_reset(
    options: workflow::WorkflowExecutionOptions,
) -> workflowservice::ResetWorkflowExecutionRequest {
    workflowservice::ResetWorkflowExecutionRequest {
        namespace: "default".into(),
        request_id: "reset".into(),
        workflow_execution: Some(execution("workflow", "")),
        post_reset_operations: vec![post_options(options, "priority")],
        ..Default::default()
    }
}

fn config_batch(operation: BatchOperation) -> workflowservice::StartBatchOperationRequest {
    workflowservice::StartBatchOperationRequest {
        namespace: "default".into(),
        job_id: "job".into(),
        reason: "options".into(),
        visibility_query: "WorkflowType = 'type'".into(),
        operation: Some(operation),
        ..Default::default()
    }
}

fn assert_config_result(status: Option<Status>, present: bool, earlier: Option<&str>) {
    let expected = earlier
        .map(|text| (Code::InvalidArgument, text))
        .or_else(|| {
            present.then_some((
                Code::Unimplemented,
                "The Time-Skipping feature is not enabled for namespace.",
            ))
        });
    assert_eq!(
        status
            .as_ref()
            .map(|status| (status.code(), status.message())),
        expected
    );
}

fn inject_earlier_fault<T>(
    request: &mut T,
    faults: Vec<Fault<T>>,
    index: Option<usize>,
) -> Option<&'static str> {
    let index = index?;
    let frontend: Vec<_> = faults
        .into_iter()
        .filter(|fault| !matches!(fault.name, "input" | "signal input"))
        .collect();
    let fault = &frontend[index % frontend.len()];
    (fault.apply)(request);
    Some(fault.text)
}

proptest! {
    // Feature: v132-gated-surfaces, Property 1: any present time-skipping config is refused at its place in order
    #[test]
    fn time_skipping_refusal_respects_request_order(
        config in time_skipping_config(),
        earlier in prop::option::of(0usize..48),
    ) {
        let present = config.is_some();
        let mut request = start();
        request.time_skipping_config = config.clone();
        let fault = inject_earlier_fault(&mut request, start_faults(), earlier);
        assert_config_result(start_request_to_edge(request.clone()).err().map(proto_conversion_status), present, fault);
        let composed = multi_operation_request_to_edge(multi_operation(request, update("workflow")));
        match composed {
            Ok(_) => prop_assert!(!present && fault.is_none()),
            Err(error) => {
                let status = multi_operation_request_error_to_status(error);
                prop_assert_eq!(status.message(), "Update-with-Start could not be executed.");
                let details = RpcStatus::decode(status.details()).unwrap();
                let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
                    details.details[0].value.as_slice()
                ).unwrap();
                prop_assert_eq!(failure.statuses.len(), 2);
                let start = &failure.statuses[0];
                prop_assert_eq!(start.code, status.code() as i32);
                assert_config_result(Some(Status::new(status.code(), &start.message)), present, fault);
                prop_assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
                prop_assert_eq!(&failure.statuses[1].message, "Operation was aborted.");
            }
        }

        let mut signal = signal_with_start();
        signal.time_skipping_config = config.clone();
        let fault = inject_earlier_fault(&mut signal, signal_with_start_faults(), earlier);
        assert_config_result(signal_with_start_request_to_edge(signal).err().map(proto_conversion_status), present, fault);

        let options = workflow::WorkflowExecutionOptions { time_skipping_config: config, ..Default::default() };
        let mut update = options_request(options.clone(), &["priority"]);
        let bad_path = invalid_mask_path("error parsing UpdateMask", r#""bad""#);
        let fault = earlier.map(|index| match index % 4 {
            0 => { update.workflow_execution = None; "WorkflowId is not set on request." }
            1 => { update.update_mask = None; "UpdateMask is required" }
            2 => { update.update_mask.as_mut().unwrap().paths = vec!["bad".into()]; bad_path.as_str() }
            _ => {
                update.workflow_execution_options.as_mut().unwrap().priority =
                    Some(proto_common::Priority { priority_key: -1, ..Default::default() });
                "priority key can't be negative"
            }
        });
        assert_config_result(update_workflow_execution_options_request_to_edge(update).err().map(proto_conversion_status), present, fault);

        let mut reset = time_skipping_reset(options.clone());
        let fault = earlier.map(|index| match index % 3 {
            0 => { reset.request_id.clear(); "RequestId is not set on request." }
            1 => { reset.workflow_execution = None; "Execution is not set on request." }
            _ => { reset.workflow_execution = Some(execution("workflow", "bad")); "Invalid RunId." }
        });
        let post_reset_operations = reset.post_reset_operations.clone();
        assert_config_result(reset_request_to_edge(reset).err().map(proto_conversion_status), present, fault);

        for operation in [
            BatchOperation::UpdateWorkflowOptionsOperation(proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
                workflow_execution_options: Some(options),
                update_mask: Some(Default::default()),
                ..Default::default()
            }),
            BatchOperation::ResetOperation(proto_batch::BatchOperationReset {
                options: Some(proto_common::ResetOptions {
                    target: Some(proto_common::reset_options::Target::FirstWorkflowTask(())),
                    ..Default::default()
                }),
                post_reset_operations,
                ..Default::default()
            })
        ] {
            let mut batch = config_batch(operation);
            let fault = earlier.map(|index| match batch.operation.as_mut().unwrap() {
                BatchOperation::UpdateWorkflowOptionsOperation(op) if index % 2 == 0 => {
                    op.update_mask = None; "must provide UpdateMask"
                }
                BatchOperation::ResetOperation(op) if index % 2 == 0 => {
                    op.options.as_mut().unwrap().target = None; "batch reset missing target"
                }
                _ => { batch.job_id.clear(); "JobId is not set on request." }
            });
            assert_config_result(start_batch_request_to_edge(batch).err().map(batch_translate_error_status), present, fault);
        }
    }

    // Feature: v132-gated-surfaces, Property 3: partial time-skipping masks are refused after versioning faults
    #[test]
    fn time_skipping_partial_masks_follow_versioning_faults(
        paths in prop::collection::vec(prop::sample::select({
            let mut paths = Vec::new();
            table_paths(WORKFLOW_EXECUTION_OPTIONS_FIELDS, "", &mut paths);
            paths
        }), 0..16),
    ) {
        let has = |name| paths.iter().any(|path| path == name);
        let expected = if has("versioning_override.behavior") != has("versioning_override.deployment") {
            Some("error applying update_options: versioning_override fields must be updated together")
        } else if paths.iter().any(|path| {
            path.starts_with("versioning_override.")
                && path != "versioning_override.behavior"
                && path != "versioning_override.deployment"
        }) {
            Some(PARTIAL_OVERRIDE)
        } else if paths.iter().any(|path| path.starts_with("time_skipping_config.")) {
            Some(PARTIAL_TIME_SKIPPING)
        } else {
            None
        };
        let change = workflow_execution_options_change(None, Some(prost_types::FieldMask { paths }));
        prop_assert_eq!(change.mask_fault, None);
        prop_assert_eq!(change.merge_fault.as_deref(), expected);
    }
}

#[test]
fn reset_refuses_unknown_reapply_type_without_post_operations() {
    let mut reset = workflowservice::ResetWorkflowExecutionRequest {
        request_id: "reset".into(),
        workflow_execution: Some(execution("workflow", "")),
        reset_reapply_type: 42,
        ..Default::default()
    };
    for value in [42, -1, i32::MIN, i32::MAX] {
        reset.reset_reapply_type = value;
        let status = proto_conversion_status(reset_request_to_edge(reset.clone()).unwrap_err());
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(
            status.message(),
            format!("unknown reset reapply type: {value}")
        );
    }
    reset.workflow_execution = Some(execution("workflow", "bad"));
    assert_eq!(refusal(reset_request_to_edge(reset)), "Invalid RunId.");
}

#[test]
fn time_skipping_reset_checks_reapply_before_all_configs_before_any_merge() {
    let mut reset = time_skipping_reset(workflow::WorkflowExecutionOptions {
        time_skipping_config: Some(Default::default()),
        ..Default::default()
    });
    reset
        .post_reset_operations
        .insert(0, post_options(Default::default(), "bad"));
    reset.reset_reapply_type = 42;
    let status = proto_conversion_status(reset_request_to_edge(reset.clone()).unwrap_err());
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "unknown reset reapply type: 42");
    reset.reset_reapply_type = 0;
    assert_config_result(
        reset_request_to_edge(reset)
            .err()
            .map(proto_conversion_status),
        true,
        None,
    );
}

fn invalid_mask_path(prefix: &str, quoted: &str) -> String {
    format!(
        "{prefix}: proto: invalid path {quoted} for message \
         \"temporal.api.workflow.v1.WorkflowExecutionOptions\""
    )
}

/// UpdateWorkflowExecutionOptions refuses the first path of the mask that is
/// not a path of the options message, with protobuf-go's text: each segment
/// must be the proto name of a field of the message before it
/// (service/frontend/workflow_handler.go:6818-6821 @ v1.31.0;
/// google.golang.org/protobuf v1.36.10 types/known/fieldmaskpb `Append`,
/// `numValidPaths`, `rangeFields`).
#[test]
fn update_workflow_execution_options_refuses_a_path_that_is_not_the_messages() {
    let invalid: [(&str, &str); 14] = [
        ("no_such_field", r#""no_such_field""#),
        // A lowerCamel name is not a proto name.
        ("versioningOverride", r#""versioningOverride""#),
        ("priority.priorityKey", r#""priority.priorityKey""#),
        ("priority.fairnessKey", r#""priority.fairnessKey""#),
        ("priority.fairnessWeight", r#""priority.fairnessWeight""#),
        // A segment after a scalar field.
        (
            "priority.priority_key.value",
            r#""priority.priority_key.value""#,
        ),
        (
            "versioning_override.pinned_version.x",
            r#""versioning_override.pinned_version.x""#,
        ),
        // An empty segment.
        ("", r#""""#),
        ("priority.", r#""priority.""#),
        (".priority", r#"".priority""#),
        ("priority..priority_key", r#""priority..priority_key""#),
        // Surrounding space is part of the name.
        (" priority", r#"" priority""#),
        // The path is quoted as Go's %q quotes it.
        ("a\"b\\c", r#""a\"b\\c""#),
        ("a\tb\u{1}", r#""a\tb\x01""#),
    ];
    for (path, quoted) in invalid {
        assert_eq!(
            refusal(update_workflow_execution_options_request_to_edge(
                options_request(Default::default(), &["priority", path, "also_invalid"])
            )),
            invalid_mask_path("error parsing UpdateMask", quoted),
            "{path:?}"
        );
    }

    let nested = [
        "versioning_override.pinned",
        "versioning_override.pinned.behavior",
        "versioning_override.pinned.version",
        "versioning_override.pinned.version.build_id",
        "versioning_override.pinned.version.deployment_name",
        "versioning_override.auto_upgrade",
        "versioning_override.pinned_version",
        "versioning_override.deployment.series_name",
        "versioning_override.deployment.build_id",
        "versioning_override.one_time",
        "versioning_override.one_time.target_deployment_version.build_id",
    ];
    let unused = ["time_skipping_config"];
    for path in nested {
        let translated = update_workflow_execution_options_request_to_edge(options_request(
            Default::default(),
            &[path],
        ))
        .unwrap();
        assert_eq!(
            translated.merge_fault.as_deref(),
            Some(PARTIAL_OVERRIDE),
            "{path}"
        );
    }
    let options = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::AutoUpgrade(true)),
            ..Default::default()
        }),
        priority: Some(proto_common::Priority {
            priority_key: 3,
            ..Default::default()
        }),
        ..Default::default()
    };
    for path in [
        "time_skipping_config.enabled",
        "time_skipping_config.disable_propagation",
        "time_skipping_config.fast_forward_config",
        "time_skipping_config.fast_forward_config.id",
        "time_skipping_config.fast_forward_config.duration.seconds",
        "time_skipping_config.max_session_skip_count",
    ] {
        let translated =
            update_workflow_execution_options_request_to_edge(options_request(options(), &[path]))
                .unwrap();
        assert_eq!(
            translated.merge_fault.as_deref(),
            Some(PARTIAL_TIME_SKIPPING),
            "{path}"
        );
    }
    for path in unused {
        let translated =
            update_workflow_execution_options_request_to_edge(options_request(options(), &[path]))
                .unwrap_or_else(|error| panic!("{path}: {error}"));
        assert_eq!(
            translated.versioning_override,
            VersioningOverrideChange::Unchanged,
            "{path}"
        );
        assert_eq!(translated.priority, PriorityChange::Unchanged, "{path}");
        assert_eq!(translated.merge_fault, None, "{path}");
    }
    let translated =
        update_workflow_execution_options_request_to_edge(options_request(options(), &unused))
            .unwrap();
    assert_eq!(translated.priority, PriorityChange::Unchanged);

    // The paths the merge uses.
    let translated = update_workflow_execution_options_request_to_edge(options_request(
        options(),
        &["versioning_override", "priority.priority_key"],
    ))
    .unwrap();
    assert_eq!(
        translated.versioning_override,
        VersioningOverrideChange::Set(VersioningOverride::AutoUpgrade)
    );
    assert_eq!(
        translated.priority,
        PriorityChange::Patch {
            priority_key: Some(3),
            fairness_key: None,
            fairness_weight: None,
        }
    );
}

fn table_paths(fields: &[MaskField], prefix: &str, paths: &mut Vec<String>) {
    for field in fields {
        let path = format!("{prefix}{}", field.name);
        table_paths(field.fields, &format!("{path}."), paths);
        paths.push(path);
    }
}

/// The table of mask paths is the options message's descriptor: every field
/// by its proto name, with the fields of each singular message beneath it.
#[test]
fn the_mask_path_table_is_the_options_messages_descriptor() {
    use prost_reflect::{DescriptorPool, Kind, MessageDescriptor};

    fn paths_of(message: &MessageDescriptor, prefix: &str, paths: &mut Vec<String>) {
        for field in message.fields() {
            let path = format!("{prefix}{}", field.name());
            assert!(
                !field.is_list() && !field.is_map(),
                "{path}: a list or map ends a path, which the table does not model"
            );
            if let Kind::Message(inner) = field.kind() {
                paths_of(&inner, &format!("{path}."), paths);
            }
            paths.push(path);
        }
    }
    let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
    let message = pool
        .get_message_by_name("temporal.api.workflow.v1.WorkflowExecutionOptions")
        .unwrap();
    let (mut described, mut table) = (Vec::new(), Vec::new());
    paths_of(&message, "", &mut described);
    table_paths(WORKFLOW_EXECUTION_OPTIONS_FIELDS, "", &mut table);
    described.sort();
    table.sort();
    assert_eq!(table, described);
    for path in &described {
        assert!(is_workflow_execution_options_path(path), "{path}");
    }
}

/// The frontend checks the priority on every call, after the mask, whatever
/// the mask names; history's checks of the override and the merge's own fault
/// travel with the request, because they follow the workflow's lookup
/// (service/frontend/workflow_handler.go:6818-6824;
/// service/history/api/updateworkflowoptions/api.go:35-90, 189-203
/// @ v1.31.0).
#[test]
fn update_workflow_execution_options_checks_the_priority_whatever_the_mask_names() {
    let bad_priority = || workflow::WorkflowExecutionOptions {
        priority: Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..Default::default()
    };
    for paths in [&[][..], &["versioning_override"], &["time_skipping_config"]] {
        assert_eq!(
            refusal(update_workflow_execution_options_request_to_edge(
                options_request(bad_priority(), paths)
            )),
            "priority key can't be negative",
            "{paths:?}"
        );
    }
    // The mask is checked first.
    assert_eq!(
        refusal(update_workflow_execution_options_request_to_edge(
            options_request(bad_priority(), &["nope"])
        )),
        invalid_mask_path("error parsing UpdateMask", r#""nope""#)
    );

    // A faulty override is history's to report, whatever the mask names.
    let bad_override = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Unspecified
                        as i32,
                    version: None,
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    };
    for paths in [&[][..], &["priority"], &["versioning_override"]] {
        let translated = update_workflow_execution_options_request_to_edge(options_request(
            bad_override(),
            paths,
        ))
        .unwrap();
        assert_eq!(
            translated.override_fault.as_deref(),
            Some("must provide version if override is pinned."),
            "{paths:?}"
        );
        assert_eq!(
            translated.versioning_override,
            VersioningOverrideChange::Unchanged
        );
    }
    // A sound override is carried for its task queue check, named or not.
    let pinned = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version: Some(deployment_proto::WorkerDeploymentVersion {
                        deployment_name: "deployment".into(),
                        build_id: "build".into(),
                    }),
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    };
    let translated =
        update_workflow_execution_options_request_to_edge(options_request(pinned(), &[])).unwrap();
    assert!(translated.checked_override.is_some());
    assert_eq!(
        translated.versioning_override,
        VersioningOverrideChange::Unchanged
    );

    // The two deprecated override fields named apart: the merge's fault,
    // whichever is named and whatever else is.
    for paths in [
        &["versioning_override.behavior"][..],
        &["versioning_override.deployment"],
        &["versioning_override", "versioning_override.deployment"],
    ] {
        let translated =
            update_workflow_execution_options_request_to_edge(options_request(pinned(), paths))
                .unwrap();
        assert_eq!(
            translated.merge_fault.as_deref(),
            Some(
                "error applying update_options: versioning_override fields must be updated together"
            ),
            "{paths:?}"
        );
        assert_eq!(
            translated.versioning_override,
            VersioningOverrideChange::Unchanged
        );
    }
    let translated = update_workflow_execution_options_request_to_edge(options_request(
        pinned(),
        &[
            "versioning_override.behavior",
            "versioning_override.deployment",
        ],
    ))
    .unwrap();
    assert_eq!(translated.merge_fault, None);
    assert!(matches!(
        translated.versioning_override,
        VersioningOverrideChange::Set(_)
    ));
}

/// A reset's post-reset options operation: v1.31.0 validates the requested
/// override before the reset, whatever the mask names and without filling in
/// a version, meets the mask's faults when the merge runs, with the merge's
/// prefix, and makes no check of the priority or of the operation's presence
/// (service/history/api/resetworkflow/api.go:222-240;
/// service/history/ndc/workflow_resetter.go:1180-1193;
/// service/history/api/updateworkflowoptions/api.go:128-142, 183-203
/// @ v1.31.0).
#[test]
fn a_resets_options_operation_is_checked_as_history_checks_it() {
    let reset = |options: Option<workflow::WorkflowExecutionOptions>, paths: Option<&[&str]>| {
        reset_request_to_edge(workflowservice::ResetWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(execution("workflow", "")),
            request_id: "request".into(),
            workflow_task_finish_event_id: 4,
            post_reset_operations: vec![workflow::PostResetOperation {
                variant: Some(
                    workflow::post_reset_operation::Variant::UpdateWorkflowOptions(
                        workflow::post_reset_operation::UpdateWorkflowOptions {
                            workflow_execution_options: options,
                            update_mask: paths.map(|paths| prost_types::FieldMask {
                                paths: paths.iter().map(|path| (*path).to_owned()).collect(),
                            }),
                        },
                    ),
                ),
            }],
            ..Default::default()
        })
    };
    let pinned_without_version = || workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version: None,
                },
            )),
            ..Default::default()
        }),
        priority: Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..Default::default()
    };

    // Neither the options nor the mask is required.
    assert!(reset(None, None).is_ok());
    assert!(reset(Some(Default::default()), Some(&[])).is_ok());
    // The priority is not checked.
    let mut bad_priority = pinned_without_version();
    bad_priority.versioning_override = None;
    assert!(reset(Some(bad_priority), Some(&["time_skipping_config"])).is_ok());

    // The override first, whatever the mask names, with no version filled in.
    assert_eq!(
        refusal(reset(Some(pinned_without_version()), Some(&["nope"]))),
        "must provide version if override is pinned."
    );
    assert_eq!(
        refusal(reset(Some(pinned_without_version()), None)),
        "must provide version if override is pinned."
    );
    // Then the mask's paths, with the merge's prefix.
    assert_eq!(
        refusal(reset(
            Some(Default::default()),
            Some(&["versioning_override.behavior", "priority.priorityKey"])
        )),
        invalid_mask_path("error applying update_options", r#""priority.priorityKey""#)
    );
    // Then the merge's own fault.
    assert_eq!(
        refusal(reset(
            Some(Default::default()),
            Some(&["versioning_override.behavior"])
        )),
        "error applying update_options: versioning_override fields must be updated together"
    );
    assert_eq!(
        refusal(reset(
            Some(Default::default()),
            Some(&["time_skipping_config.enabled"])
        )),
        PARTIAL_TIME_SKIPPING
    );
    assert_eq!(
        refusal(reset(
            Some(Default::default()),
            Some(&["versioning_override.pinned"])
        )),
        PARTIAL_OVERRIDE
    );
}

/// The batch refuses a present time-skipping config at start, but every
/// target encounters its own merge fault (service/frontend/workflow_handler.go:5841-5849,
/// service/worker/batcher/activities.go:780-791 @ v1.32.0).
#[test]
fn a_batchs_options_operation_reads_the_mask_as_the_call_does() {
    use crate::translate::batch::BatchTranslateError;
    use tokeira_proto::public::temporal::api::batch::v1 as batch;
    use tokeira_runtime::{BatchOperationParams, BatchOptionsFaults};

    let start = |options: Option<workflow::WorkflowExecutionOptions>, paths: Option<&[&str]>| {
        start_batch_request_to_edge(workflowservice::StartBatchOperationRequest {
            namespace: "default".into(),
            job_id: "job".into(),
            reason: "reason".into(),
            visibility_query: "WorkflowType = 'type'".into(),
            operation: Some(
                workflowservice::start_batch_operation_request::Operation::UpdateWorkflowOptionsOperation(
                    batch::BatchOperationUpdateWorkflowExecutionOptions {
                        identity: "client".into(),
                        workflow_execution_options: options,
                        update_mask: paths.map(|paths| prost_types::FieldMask {
                            paths: paths.iter().map(|path| (*path).to_owned()).collect(),
                        }),
                    },
                ),
            ),
            ..Default::default()
        })
    };
    // What a client receives: the call's status code and its whole message.
    let refused = |result: Result<_, BatchTranslateError>| match result {
        Err(error @ BatchTranslateError::InvalidArgument(_)) => {
            let status = crate::grpc::workflow_service::batch_translate_error_status(error);
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(status.details().is_empty(), "a plain InvalidArgument");
            status.message().to_owned()
        }
        other => panic!(
            "expected a refusal, got {:?}",
            other.map(|_: crate::translate::batch::StartBatchOperationRequest| ())
        ),
    };
    let carried =
        |result: Result<crate::translate::batch::StartBatchOperationRequest, _>| match result
            .expect("the batch starts")
            .operation_params
        {
            BatchOperationParams::UpdateWorkflowExecutionOptions { faults, .. } => faults,
            other => panic!("expected an options batch, got {other:?}"),
        };

    assert_eq!(
        refused(start(None, Some(&[]))),
        "must provide UpdateOptions"
    );
    assert_eq!(
        refused(start(Some(Default::default()), None)),
        "must provide UpdateMask"
    );
    assert_eq!(
        carried(start(
            Some(Default::default()),
            Some(&["priority.priorityKey"])
        )),
        BatchOptionsFaults {
            request: Some(invalid_mask_path(
                "error parsing UpdateMask",
                r#""priority.priorityKey""#
            )),
            ..Default::default()
        }
    );
    assert_eq!(
        carried(start(
            Some(Default::default()),
            Some(&["time_skipping_config.enabled"])
        )),
        BatchOptionsFaults {
            merge: Some(PARTIAL_TIME_SKIPPING.into()),
            ..Default::default()
        }
    );
    assert_eq!(
        carried(start(
            Some(Default::default()),
            Some(&["versioning_override.deployment"])
        )),
        BatchOptionsFaults {
            merge: Some(
                "error applying update_options: versioning_override fields must be updated together"
                    .to_owned()
            ),
            ..Default::default()
        }
    );
    assert_eq!(
        carried(start(
            Some(workflow::WorkflowExecutionOptions {
                priority: Some(proto_common::Priority {
                    priority_key: -1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            Some(&[])
        )),
        BatchOptionsFaults {
            request: Some("priority key can't be negative".to_owned()),
            ..Default::default()
        }
    );
    assert_eq!(
        carried(start(
            Some(workflow::WorkflowExecutionOptions {
                versioning_override: Some(workflow::VersioningOverride::default()),
                ..Default::default()
            }),
            Some(&[])
        )),
        BatchOptionsFaults {
            versioning_override: Some("override behavior is required".to_owned()),
            ..Default::default()
        }
    );
    assert!(carried(start(Some(Default::default()), Some(&[]))).is_empty());
    assert_eq!(
        carried(start(
            Some(Default::default()),
            Some(&["versioning_override.pinned", "priority.priority_key"])
        ))
        .merge
        .as_deref(),
        Some(PARTIAL_OVERRIDE)
    );
    for behavior in [1, 42] {
        let options = workflow::WorkflowExecutionOptions {
            versioning_override: Some(workflow::VersioningOverride {
                r#override: Some(workflow::versioning_override::Override::Pinned(
                    workflow::versioning_override::PinnedOverride {
                        behavior,
                        version: None,
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let checks = carried(start(Some(options), Some(&["priority"])));
        assert_eq!(checks.implied_pinned, Some(behavior));
        assert!(!checks.is_empty());
    }
}

#[test]
#[allow(deprecated)]
fn a_versioning_override_is_read_as_v1_32_0_validates_it() {
    use workflow::versioning_override::{
        OneTimeOverride, Override, PinnedOverride, PinnedOverrideBehavior,
    };

    const PINNED: i32 = enums::VersioningBehavior::Pinned as i32;
    const AUTO_UPGRADE: i32 = enums::VersioningBehavior::AutoUpgrade as i32;
    let modern = |behavior: i32, version: Option<(&str, &str)>| workflow::VersioningOverride {
        r#override: Some(Override::Pinned(PinnedOverride {
            behavior,
            version: version.map(|(deployment_name, build_id)| {
                deployment_proto::WorkerDeploymentVersion {
                    deployment_name: deployment_name.into(),
                    build_id: build_id.into(),
                }
            }),
        })),
        ..Default::default()
    };
    let deprecated = |behavior: i32, deployment: Option<(&str, &str)>, pinned_version: &str| {
        workflow::VersioningOverride {
            behavior,
            deployment: deployment.map(|(series_name, build_id)| deployment_proto::Deployment {
                series_name: series_name.into(),
                build_id: build_id.into(),
            }),
            pinned_version: pinned_version.into(),
            r#override: None,
        }
    };
    let one_time = || {
        Override::OneTime(OneTimeOverride {
            target_deployment_version: Some(deployment_proto::WorkerDeploymentVersion {
                deployment_name: "d".into(),
                build_id: "target".into(),
            }),
        })
    };
    let pin = |deployment_series: &str, build_id: &str| {
        Ok(Some(VersioningOverride::Pinned {
            deployment_series: deployment_series.into(),
            build_id: build_id.into(),
        }))
    };
    let unchecked_pin = |deployment_series: &str, build_id: &str| {
        Ok(Some(VersioningOverride::PinnedDeployment {
            deployment_series: deployment_series.into(),
            build_id: build_id.into(),
        }))
    };
    let fault = |text: &str| Err(text.to_owned());
    let invalid_version = |quoted: &str| {
        Err(format!(
            "invalid version string {quoted}, expected format is \"<deployment_name>.<build_id>\""
        ))
    };
    let pinned_behavior = PinnedOverrideBehavior::Pinned as i32;

    let cases: Vec<(
        &str,
        workflow::VersioningOverride,
        Result<Option<VersioningOverride>, String>,
    )> = vec![
        // The modern forms.
        (
            "auto_upgrade",
            workflow::VersioningOverride {
                r#override: Some(Override::AutoUpgrade(true)),
                ..Default::default()
            },
            Ok(Some(VersioningOverride::AutoUpgrade)),
        ),
        (
            "auto_upgrade wins over the deprecated fields",
            workflow::VersioningOverride {
                r#override: Some(Override::AutoUpgrade(true)),
                ..deprecated(PINNED, None, "")
            },
            Ok(Some(VersioningOverride::AutoUpgrade)),
        ),
        (
            "pinned",
            modern(pinned_behavior, Some(("d", "b"))),
            pin("d", "b"),
        ),
        (
            "pinned: the version before the behavior",
            modern(0, None),
            fault("must provide version if override is pinned."),
        ),
        (
            "pinned without a version",
            modern(pinned_behavior, None),
            fault("must provide version if override is pinned."),
        ),
        (
            "pinned with an unspecified behavior",
            modern(0, Some(("d", "b"))),
            fault("must specify pinned override behavior if override is pinned."),
        ),
        // Only UNSPECIFIED is refused.
        (
            "pinned with an unknown behavior",
            modern(7, Some(("d", "b"))),
            Ok(Some(VersioningOverride::PinnedUnrecognised {
                version: WorkerDeploymentVersionRef {
                    deployment_name: "d".into(),
                    build_id: "b".into(),
                },
                behavior: 7,
            })),
        ),
        // The version's names are left to the task queue check.
        (
            "pinned with empty names",
            modern(pinned_behavior, Some(("", ""))),
            pin("", ""),
        ),
        (
            "pinned wins over the deprecated fields",
            workflow::VersioningOverride {
                behavior: AUTO_UPGRADE,
                pinned_version: "x.y".into(),
                ..modern(pinned_behavior, Some(("d", "b")))
            },
            pin("d", "b"),
        ),
        // `auto_upgrade = false` is refused, whatever else is set.
        (
            "auto_upgrade false alone",
            workflow::VersioningOverride {
                r#override: Some(Override::AutoUpgrade(false)),
                ..Default::default()
            },
            fault("auto-upgrade override must be true"),
        ),
        (
            "auto_upgrade false with the deprecated fields",
            workflow::VersioningOverride {
                r#override: Some(Override::AutoUpgrade(false)),
                ..deprecated(PINNED, None, "d.b")
            },
            fault("auto-upgrade override must be true"),
        ),
        (
            "one_time alone",
            workflow::VersioningOverride {
                r#override: Some(one_time()),
                ..Default::default()
            },
            Ok(Some(VersioningOverride::OneTime {
                target: WorkerDeploymentVersionRef {
                    deployment_name: "d".into(),
                    build_id: "target".into(),
                },
            })),
        ),
        (
            "one_time with deprecated fields",
            workflow::VersioningOverride {
                r#override: Some(one_time()),
                ..deprecated(PINNED, Some(("d", "b")), "")
            },
            Ok(Some(VersioningOverride::OneTime {
                target: WorkerDeploymentVersionRef {
                    deployment_name: "d".into(),
                    build_id: "target".into(),
                },
            })),
        ),
        (
            "one_time without a target",
            workflow::VersioningOverride {
                r#override: Some(Override::OneTime(Default::default())),
                ..deprecated(AUTO_UPGRADE, None, "")
            },
            fault("must provide target deployment version if override is one-time."),
        ),
        // The deprecated fields.
        (
            "nothing set",
            workflow::VersioningOverride::default(),
            fault("override behavior is required"),
        ),
        (
            "an unknown behavior",
            deprecated(7, None, ""),
            fault("override behavior 7 not recognized"),
        ),
        (
            "PINNED alone",
            deprecated(PINNED, None, ""),
            fault("must provide deployment (deprecated) or pinned version if behavior is 'PINNED'"),
        ),
        (
            "PINNED with a deployment",
            deprecated(PINNED, Some(("d", "b")), ""),
            unchecked_pin("d", "b"),
        ),
        (
            "the deployment before the pinned version",
            deprecated(PINNED, Some(("d", "b")), "not a version"),
            unchecked_pin("d", "b"),
        ),
        (
            "an empty deployment name",
            deprecated(PINNED, Some(("", "b")), ""),
            fault("deployment name cannot be empty"),
        ),
        (
            "an empty deployment",
            deprecated(PINNED, Some(("", "")), "d.b"),
            fault("deployment name cannot be empty"),
        ),
        (
            "a deployment name with a period",
            deprecated(PINNED, Some(("d.e", "b")), ""),
            fault("deployment name cannot contain '.' or ':'"),
        ),
        (
            "a deployment name with a colon",
            deprecated(PINNED, Some(("d:e", "")), ""),
            fault("deployment name cannot contain '.' or ':'"),
        ),
        (
            "an empty build ID",
            deprecated(PINNED, Some(("d", "")), ""),
            fault("deployment build ID cannot be empty"),
        ),
        (
            "a pinned version",
            deprecated(PINNED, None, "d.b"),
            pin("d", "b"),
        ),
        (
            "a pinned version is split at its first period",
            deprecated(PINNED, None, "d.b.c"),
            pin("d", "b.c"),
        ),
        (
            "a colon after the period belongs to the build ID",
            deprecated(PINNED, None, "d.b:c"),
            pin("d", "b:c"),
        ),
        (
            "a colon before the period splits",
            deprecated(PINNED, None, "d:b.c"),
            pin("d", "b.c"),
        ),
        (
            "a colon and no period",
            deprecated(PINNED, None, "d:b"),
            invalid_version(r#""d:b""#),
        ),
        (
            "no delimiter",
            deprecated(PINNED, None, "version"),
            invalid_version(r#""version""#),
        ),
        (
            "an empty deployment name in the string",
            deprecated(PINNED, None, ".b"),
            invalid_version(r#"".b""#),
        ),
        (
            "an empty build ID in the string",
            deprecated(PINNED, None, "d."),
            invalid_version(r#""d.""#),
        ),
        (
            "the string is quoted as Go quotes it",
            deprecated(PINNED, None, "a\"b\n"),
            invalid_version(r#""a\"b\n""#),
        ),
        // Tokeira's own: the name v1.31.0 reads as no version.
        (
            "unversioned",
            deprecated(PINNED, None, "__unversioned__"),
            invalid_version(r#""__unversioned__""#),
        ),
        (
            "AUTO_UPGRADE",
            deprecated(AUTO_UPGRADE, None, ""),
            Ok(Some(VersioningOverride::AutoUpgrade)),
        ),
        (
            "AUTO_UPGRADE with a deployment",
            deprecated(AUTO_UPGRADE, Some(("", "")), "d.b"),
            fault("only provide deployment if behavior is 'PINNED'"),
        ),
        (
            "AUTO_UPGRADE with a pinned version",
            deprecated(AUTO_UPGRADE, None, "d.b"),
            fault("only provide pinned version if behavior is 'PINNED'"),
        ),
        (
            "an unspecified behavior with a deployment",
            deprecated(0, Some(("d", "b")), "d.b"),
            fault("override behavior is required"),
        ),
    ];
    for (name, sent, expected) in cases {
        let read = versioning_override_to_edge(Some(sent.clone())).map_err(|error| match error {
            ProtoConversionError::InvalidArgument(text) => text,
            other => panic!("{name}: an InvalidArgument, got {other:?}"),
        });
        assert_eq!(read, expected, "{name}");

        // Every start reads it the same way, and so does an options change.
        let mut request = start();
        request.versioning_override = Some(sent.clone());
        let started = start_request_to_edge(request)
            .map(|request| request.versioning_override)
            .map_err(|error| error.to_string());
        assert_eq!(started, expected, "{name}: StartWorkflowExecution");
        let mut request = signal_with_start();
        request.versioning_override = Some(sent.clone());
        let started = signal_with_start_request_to_edge(request)
            .map(|request| request.versioning_override)
            .map_err(|error| error.to_string());
        assert_eq!(
            started, expected,
            "{name}: SignalWithStartWorkflowExecution"
        );
        let change = workflow_execution_options_change(
            Some(workflow::WorkflowExecutionOptions {
                versioning_override: Some(sent),
                ..Default::default()
            }),
            Some(prost_types::FieldMask { paths: Vec::new() }),
        );
        // An options change fills in a pinned override's missing version
        // from the workflow, so that form is not a fault there.
        if change.implied_pinned.is_none() {
            assert_eq!(
                change
                    .override_fault
                    .map_or(Ok(change.checked_override), Err),
                expected,
                "{name}: UpdateWorkflowExecutionOptions"
            );
        }
    }
    assert!(matches!(versioning_override_to_edge(None), Ok(None)));

    // Only a pin made with a version is checked against the task queue.
    assert!(
        VersioningOverride::Pinned {
            deployment_series: "d".into(),
            build_id: "b".into()
        }
        .checks_membership()
    );
    assert!(
        !VersioningOverride::PinnedDeployment {
            deployment_series: "d".into(),
            build_id: "b".into()
        }
        .checks_membership()
    );
    assert!(!VersioningOverride::AutoUpgrade.checks_membership());
}

/// Tokeira's own refusals of a start, and the fault of a signal-with-start's
/// signal, travel with the request: v1.31.0 has no check where the first are
/// made, and checks the second after the override's pinned version
/// (service/history/api/signalwithstartworkflow/api.go:74;
/// service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:85
/// @ v1.31.0).
#[test]
fn refusals_made_after_historys_checks_travel_with_the_request() {
    type Apply = fn(&mut Start);
    let own_faults: [(&str, Apply); 2] = [
        ("continued_failure", |request| {
            request.continued_failure = Some(Default::default());
        }),
        ("last_completion_result", |request| {
            request.last_completion_result = Some(Default::default());
        }),
    ];
    for (field, apply) in own_faults {
        let mut request = start();
        apply(&mut request);
        let translated = start_request_to_edge(request.clone()).expect(field);
        assert_eq!(
            translated.own_refusal,
            Some(format!(
                "missing required field: StartWorkflowExecutionRequest.{field}"
            ))
        );
        // A fault v1.31.0 finds is still refused at once.
        request.input = Some(oversized_input());
        assert_eq!(
            refusal(start_request_to_edge(request)),
            "Blob data size exceeds limit.",
            "{field}"
        );
    }
    assert_eq!(start_request_to_edge(start()).unwrap().own_refusal, None);

    let mut request = signal_with_start();
    request.signal_input = Some(oversized_input());
    let translated = signal_with_start_request_to_edge(request.clone()).unwrap();
    assert_eq!(
        translated.signal_refusal.as_deref(),
        Some("Blob data size exceeds limit.")
    );
    // The start's own limits are still history's first check.
    request.signal_input = None;
    request.input = Some(oversized_input());
    assert_eq!(
        refusal(signal_with_start_request_to_edge(request)),
        "Blob data size exceeds limit."
    );
    let translated = signal_with_start_request_to_edge(signal_with_start()).unwrap();
    assert_eq!(translated.signal_refusal, None);
}

/// The activity management calls: an empty workflow ID, an absent execution
/// included, then an absent activity selector
/// (service/frontend/workflow_handler.go:6844-6858, 6882-6895, 6947-6960
/// @ v1.31.0).
#[test]
fn activity_management_calls_check_the_workflow_id_then_the_selector() {
    const SELECTOR_NOT_SET: &str = "Either Activity.Id or Activity.Type should be set on request.";

    fn check<T: std::fmt::Debug>(
        call: &str,
        translate: impl Fn(
            Option<proto_common::WorkflowExecution>,
            bool,
        ) -> Result<T, ProtoConversionError>,
    ) {
        for with_selector in [true, false] {
            assert_eq!(
                refusal(translate(None, with_selector)),
                WORKFLOW_ID_NOT_SET,
                "{call}"
            );
            assert_eq!(
                refusal(translate(Some(execution("", "")), with_selector)),
                WORKFLOW_ID_NOT_SET,
                "{call}"
            );
        }
        assert_eq!(
            refusal(translate(Some(execution("workflow", "")), false)),
            SELECTOR_NOT_SET,
            "{call}"
        );
        assert!(
            translate(Some(execution("workflow", "")), true).is_ok(),
            "{call}"
        );
    }

    check("UpdateActivityOptions", |execution, with_selector| {
        use workflowservice::update_activity_options_request::Activity;
        update_activity_options_to_edge(workflowservice::UpdateActivityOptionsRequest {
            namespace: "default".into(),
            execution,
            activity: with_selector.then(|| Activity::Id("activity".into())),
            activity_options: Some(Default::default()),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["task_queue.name".into()],
            }),
            ..Default::default()
        })
    });
    check("PauseActivity", |execution, with_selector| {
        use workflowservice::pause_activity_request::Activity;
        pause_activity_to_edge(workflowservice::PauseActivityRequest {
            namespace: "default".into(),
            execution,
            activity: with_selector.then(|| Activity::Id("activity".into())),
            ..Default::default()
        })
    });
    check("UnpauseActivity", |execution, with_selector| {
        use workflowservice::unpause_activity_request::Activity;
        unpause_activity_to_edge(workflowservice::UnpauseActivityRequest {
            namespace: "default".into(),
            execution,
            activity: with_selector.then(|| Activity::Id("activity".into())),
            ..Default::default()
        })
    });
    check("ResetActivity", |execution, with_selector| {
        use workflowservice::reset_activity_request::Activity;
        reset_activity_to_edge(workflowservice::ResetActivityRequest {
            namespace: "default".into(),
            execution,
            activity: with_selector.then(|| Activity::Id("activity".into())),
            ..Default::default()
        })
    });
}

// ── Workflow retry policies ──

/// A client start's retry policy is defaulted and then validated like an
/// activity's (`validateRetryPolicy`,
/// service/frontend/workflow_handler.go:6594-6603;
/// common/retrypolicy/retry_policy.go:32-97 @ v1.31.0).
#[test]
fn a_starts_retry_policy_is_defaulted_and_validated() {
    type Policy = proto_common::RetryPolicy;
    let translate = |policy: Option<Policy>| {
        let mut request = start();
        request.retry_policy = policy.clone();
        let mut signal = signal_with_start();
        signal.retry_policy = policy.clone();
        let mut multi = start();
        multi.retry_policy = policy;
        let plain = start_request_to_edge(request).map(|request| request.retry_policy);
        let signalled =
            signal_with_start_request_to_edge(signal).map(|request| request.retry_policy);
        let composed = multi_operation_request_to_edge(multi_operation(multi, update("workflow")))
            .map(|request| request.start.retry_policy)
            .map_err(|error| match error {
                MultiOperationRequestError::PerOperation {
                    start: Some(text),
                    update: None,
                } => text,
                other => panic!("expected the start operation's error, got {other:?}"),
            });
        // All three starts answer alike.
        match (&plain, &signalled, &composed) {
            (Ok(plain), Ok(signalled), Ok(composed)) => {
                // Compared as text: a NaN coefficient is not equal to itself.
                assert_eq!(format!("{plain:?}"), format!("{signalled:?}"));
                assert_eq!(format!("{plain:?}"), format!("{composed:?}"));
            }
            (Err(plain), Err(signalled), Err(composed)) => {
                assert_eq!(plain, composed);
                assert_eq!(plain.to_string(), signalled.to_string());
            }
            other => panic!("the three starts disagree: {other:?}"),
        }
        plain
    };

    // An absent policy stays absent.
    assert_eq!(translate(None).unwrap(), None);

    // An empty policy is defaulted: 1 s, coefficient 2, a maximum of 100 times
    // the initial interval, unlimited attempts.
    let defaulted = translate(Some(Policy::default())).unwrap().unwrap();
    assert_eq!(defaulted.initial_interval, time::Duration::seconds(1));
    assert_eq!(defaulted.backoff_coefficient, 2.0);
    assert_eq!(
        defaulted.maximum_interval,
        Some(time::Duration::seconds(100))
    );
    assert_eq!(defaulted.maximum_attempts, 0);

    let refused: [(Policy, &str); 6] = [
        (
            Policy {
                backoff_coefficient: 0.5,
                ..Default::default()
            },
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            Policy {
                backoff_coefficient: -1.0,
                ..Default::default()
            },
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            Policy {
                maximum_attempts: -1,
                ..Default::default()
            },
            "MaximumAttempts cannot be negative on retry policy.",
        ),
        (
            Policy {
                initial_interval: Some(seconds(2)),
                maximum_interval: Some(seconds(1)),
                ..Default::default()
            },
            "MaximumInterval cannot be less than InitialInterval on retry policy.",
        ),
        (
            Policy {
                non_retryable_error_types: vec!["TemporalTimeout:Bogus".into()],
                ..Default::default()
            },
            "Invalid timeout type value: Bogus.",
        ),
        // The derived maximum, 100 times an initial interval above about 2.92
        // years, wraps negative and is refused.
        (
            Policy {
                initial_interval: Some(seconds(i64::MAX / 1_000_000_000 / 100 + 1)),
                ..Default::default()
            },
            "invalid MaximumInterval set on retry policy: negative duration",
        ),
    ];
    for (policy, text) in refused {
        assert_eq!(
            translate(Some(policy.clone())).unwrap_err().to_string(),
            text,
            "{policy:?}"
        );
    }

    // The largest initial interval whose derived maximum still fits.
    let largest = i64::MAX / 1_000_000_000 / 100;
    assert!(
        translate(Some(Policy {
            initial_interval: Some(seconds(largest)),
            ..Default::default()
        }))
        .is_ok()
    );

    // A NaN coefficient is not less than 1, so it passes.
    let nan = translate(Some(Policy {
        backoff_coefficient: f64::NAN,
        ..Default::default()
    }))
    .unwrap()
    .unwrap();
    assert!(nan.backoff_coefficient.is_nan());

    // One attempt means no retries, and nothing else is validated.
    let one_attempt = translate(Some(Policy {
        maximum_attempts: 1,
        backoff_coefficient: 0.5,
        initial_interval: Some(seconds(-1)),
        maximum_interval: Some(prost_types::Duration {
            seconds: -1,
            nanos: 1,
        }),
        non_retryable_error_types: vec!["TemporalTimeout:Bogus".into()],
    }));
    assert_eq!(one_attempt.unwrap().unwrap().maximum_attempts, 1);
}

proptest! {
    // Feature: v132-worker-deployments, Property 3: override admission
    // A present oneof decides structure and target independently of legacy fields.
    #[test]
    // Deprecated fields can coexist with the modern oneof on the wire.
    #[allow(deprecated)]
    fn override_admission(
        form in 0..5u8, behavior in prop_oneof![Just(0), Just(1), any::<i32>()],
        present in any::<bool>(), legacy in 0..4i32, legacy_deployment in any::<bool>(),
        legacy_pin in any::<bool>(), name in "[a-z]{0,8}", build in "[a-z]{0,8}"
    ) {
        let wire_version = present.then(|| deployment_proto::WorkerDeploymentVersion {
            deployment_name: name.clone(),
            build_id: build.clone(),
        });
        let modern = match form {
            0 => Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride { behavior, version: wire_version },
            )),
            1 => Some(workflow::versioning_override::Override::OneTime(
                workflow::versioning_override::OneTimeOverride { target_deployment_version: wire_version },
            )),
            2 | 3 => Some(workflow::versioning_override::Override::AutoUpgrade(form == 2)),
            _ => None,
        };
        let sent = workflow::VersioningOverride {
            r#override: modern.clone(),
            behavior: legacy,
            deployment: legacy_deployment.then(|| deployment_proto::Deployment {
                series_name: "legacy".into(),
                build_id: "b".into(),
            }),
            pinned_version: if legacy_pin { "legacy.b".into() } else { String::new() },
        };
        let expected_error = match form {
            0 if !present => Some("must provide version if override is pinned."),
            0 if behavior == 0 => Some("must specify pinned override behavior if override is pinned."),
            1 if !present => Some("must provide target deployment version if override is one-time."),
            3 => Some("auto-upgrade override must be true"),
            4 => match legacy {
                0 => Some("override behavior is required"),
                1 if !legacy_deployment && !legacy_pin => Some("must provide deployment (deprecated) or pinned version if behavior is 'PINNED'"),
                2 if legacy_deployment => Some("only provide deployment if behavior is 'PINNED'"),
                2 if legacy_pin => Some("only provide pinned version if behavior is 'PINNED'"),
                3 => Some("override behavior 3 not recognized"),
                _ => None,
            },
            _ => None,
        };
        let actual = versioning_override_to_edge(Some(sent));
        if let Some(text) = expected_error {
            let status = proto_conversion_status(actual.unwrap_err());
            prop_assert_eq!(status.code(), tonic::Code::InvalidArgument);
            prop_assert_eq!(status.message(), text);
        } else {
            let value = actual.unwrap().unwrap();
            let stored = versioning_override_to_kernel(&value);
            let expected_target = match form {
                0 if behavior == 1 => Some(WorkerDeploymentVersionRef { deployment_name: name, build_id: build }),
                1 => Some(WorkerDeploymentVersionRef { deployment_name: name, build_id: build }),
                4 if legacy == 1 => Some(WorkerDeploymentVersionRef {
                    deployment_name: "legacy".into(),
                    build_id: "b".into(),
                }),
                _ => None,
            };
            prop_assert_eq!(stored.target(), expected_target.as_ref());
            prop_assert_eq!(value.checks_membership(), form <= 1 || (form == 4 && legacy == 1 && !legacy_deployment));
            if modern.is_some() {
                let described = described_versioning_override(&stored);
                prop_assert_eq!(&described.r#override, &modern);
                prop_assert_eq!(versioning_override_from_edge(&stored).r#override, modern);
                if form == 0 {
                    prop_assert_eq!(described.behavior, enums::VersioningBehavior::Pinned as i32);
                } else if form == 1 {
                    prop_assert_eq!(described.behavior, 0);
                    prop_assert!(described.pinned_version.is_empty());
                }
            }
        }
    }

    // Feature: v132-worker-deployments, Property 4: partial mask refusal
    // Order and repeated paths cannot make a nested update outrank a broken pair.
    #[test]
    fn partial_override_masks(paths in prop::collection::vec(0..10usize, 0..13)) {
        let choices = [
            "priority",
            "versioning_override",
            "versioning_override.behavior",
            "versioning_override.deployment",
            "versioning_override.pinned",
            "versioning_override.auto_upgrade",
            "versioning_override.pinned_version",
            "versioning_override.deployment.build_id",
            "versioning_override.one_time.target_deployment_version",
            "time_skipping_config.enabled",
        ];
        let expected = if paths.contains(&2) != paths.contains(&3) {
            Some("error applying update_options: versioning_override fields must be updated together")
        } else if paths.iter().any(|index| (4..=8).contains(index)) {
            Some(PARTIAL_OVERRIDE)
        } else if paths.contains(&9) {
            Some(PARTIAL_TIME_SKIPPING)
        } else {
            None
        };
        let paths: Vec<_> = paths.iter().map(|i| choices[*i]).collect();
        let update = update_workflow_execution_options_request_to_edge(options_request(Default::default(), &paths))
            .unwrap();
        prop_assert_eq!(update.merge_fault.as_deref(), expected);
    }

    // Feature: v132-worker-deployments, Property 15
    // The worker name, selected version and reported behavior have distinct precedence.
    #[test]
    fn completion_deployment_fields(
        mode in proptest::option::of(prop_oneof![Just(2i32), Just(0), Just(1), any::<i32>()]),
        name in "[a-z]{0,4}",
        build in "[a-z]{0,4}",
        legacy in any::<bool>(),
    ) {
        let versioned = mode == Some(enums::WorkerVersioningMode::Versioned as i32);
        let request = workflowservice::RespondWorkflowTaskCompletedRequest {
            deployment: legacy.then(|| deployment_proto::Deployment {
                series_name: "legacy".into(),
                build_id: "b1".into(),
            }),
            deployment_options: mode.map(|worker_versioning_mode| {
                deployment_proto::WorkerDeploymentOptions {
                    worker_versioning_mode,
                    deployment_name: name.clone(),
                    build_id: build.clone(),
                }
            }),
            versioning_behavior: enums::VersioningBehavior::Pinned as i32,
            ..Default::default()
        };
        let result = respond_completed_request_to_edge(request);
        if versioned && (name.is_empty() || build.is_empty()) {
            prop_assert_eq!(refusal(result), "Deployment name and build id must be set together.");
        } else {
            let reply = result.unwrap();
            let expected_name = if mode.is_some() && !name.is_empty() {
                Some(name.as_str())
            } else {
                legacy.then_some("legacy")
            };
            prop_assert_eq!(reply.worker_deployment_name.as_deref(), expected_name);
            let version = if versioned {
                Some((name.as_str(), build.as_str()))
            } else {
                legacy.then_some(("legacy", "b1"))
            };
            let reported = reply.deployment_version.as_ref()
                .map(|v| (v.deployment_name.as_str(), v.build_id.as_str()));
            prop_assert_eq!(reported, version);
            let behavior = if legacy && mode.is_some() && !versioned {
                VersioningBehavior::Unspecified
            } else {
                VersioningBehavior::Pinned
            };
            prop_assert_eq!(reply.versioning_behavior, behavior);
        }
    }

    // Feature: v132-worker-deployments, Property 9: poll deployment options
    // All three polls and completion report the same first invalid VERSIONED field.
    #[test]
    fn poll_deployment_options(
        mode in prop_oneof![
            Just(enums::WorkerVersioningMode::Versioned as i32),
            Just(0), Just(1), any::<i32>(),
        ],
        deployment_name in prop_oneof!["[a-z._:]{0,5}", Just("__bad".into()), Just("é".repeat(241))],
        build_id in prop_oneof!["[a-z._:]{0,5}", Just("__bad".into()), Just("é".repeat(241))],
    ) {
        let expected = if mode != enums::WorkerVersioningMode::Versioned as i32 {
            None
        } else if deployment_name.is_empty() || build_id.is_empty() {
            Some("Deployment name and build id must be set together.")
        } else if deployment_name.len() > 480 {
            Some("size of WorkerDeploymentName larger than the maximum allowed")
        } else if deployment_name.contains('.') {
            Some("worker deployment name cannot contain '.'")
        } else if deployment_name.contains(':') {
            Some("worker deployment name cannot contain ':'")
        } else if deployment_name.starts_with("__") {
            Some("WorkerDeploymentName cannot start with '__'")
        } else if build_id.len() > 480 {
            Some("size of BuildID larger than the maximum allowed")
        } else if build_id.starts_with("__") {
            Some("BuildID cannot start with '__'")
        } else {
            None
        };
        let options = deployment_proto::WorkerDeploymentOptions {
            worker_versioning_mode: mode,
            deployment_name,
            build_id,
        };
        let wf = poll_request_to_edge(workflowservice::PollWorkflowTaskQueueRequest {
            deployment_options: Some(options.clone()),
            ..Default::default()
        }).unwrap();
        let act = poll_activity_request_to_edge(workflowservice::PollActivityTaskQueueRequest {
            deployment_options: Some(options.clone()),
            ..Default::default()
        }).unwrap();
        let nexus = crate::translate::nexus::poll_request_to_edge(
            workflowservice::PollNexusTaskQueueRequest {
                namespace: "default".into(),
                deployment_options: Some(options.clone()),
                ..Default::default()
            },
        ).unwrap();
        for (metadata, scope, name, build) in [
            (
                wf.versioning,
                wf.scoped_versioned,
                wf.deployment.as_ref().map(|n| n.0.as_str()),
                wf.build_id.as_ref().map(|b| b.0.as_str()),
            ),
            (
                act.versioning,
                act.scoped_versioned,
                act.deployment.as_ref().map(|n| n.0.as_str()),
                act.build_id.as_ref().map(|b| b.0.as_str()),
            ),
            (
                nexus.versioning,
                nexus.scoped_versioned,
                nexus.deployment.as_ref().map(|v| v.deployment_name.as_str()),
                nexus.deployment.as_ref().map(|v| v.build_id.as_str()),
            ),
        ] {
            let error = crate::workflow_service::validate_poll_versioning(
                metadata, false, None, scope, name, build,
            ).err().map(tonic::Status::from);
            prop_assert_eq!(error.as_ref().map(tonic::Status::message), expected);
            if let Some(error) = error {
                prop_assert_eq!(error.code(), tonic::Code::InvalidArgument);
            }
        }
        let result = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                deployment_options: Some(options),
                ..Default::default()
            },
        );
        let error = result.err().map(proto_conversion_status);
        prop_assert_eq!(error.as_ref().map(tonic::Status::message), expected);
    }
}

#[test]
fn nul_in_start_keys_is_an_argument_error_and_input_bytes_are_opaque() {
    for field in ["WorkflowId", "WorkflowType", "TaskQueue", "RequestId"] {
        let mut request = start();
        let mut signal = signal_with_start();
        match field {
            "WorkflowId" => {
                request.workflow_id.push('\0');
                signal.workflow_id.push('\0');
            }
            "WorkflowType" => {
                request.workflow_type.as_mut().unwrap().name.push('\0');
                signal.workflow_type.as_mut().unwrap().name.push('\0');
            }
            "TaskQueue" => {
                request.task_queue = Some(normal_queue("q\0"));
                signal.task_queue = request.task_queue.clone();
            }
            _ => {
                request.request_id.push('\0');
                signal.request_id.push('\0');
            }
        }
        for error in [
            start_request_to_edge(request).unwrap_err(),
            signal_with_start_request_to_edge(signal).unwrap_err(),
        ] {
            let status = proto_conversion_status(error);
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(
                status.message(),
                format!("{field} must not contain the NUL character (U+0000).")
            );
        }
    }
    let mut request = start();
    request.input = Some(proto_common::Payloads {
        payloads: vec![proto_common::Payload {
            data: vec![0, 1, 0],
            ..Default::default()
        }],
    });
    assert_eq!(
        start_request_to_edge(request).unwrap().input.0[0].data,
        [0, 1, 0]
    );
}

#[test]
fn nul_in_worker_routing_and_activity_keys_is_refused() {
    let mut activity = workflowservice::StartActivityExecutionRequest {
        activity_id: "id\0".into(),
        activity_type: Some(proto_common::ActivityType {
            name: "type".into(),
        }),
        start_to_close_timeout: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        ..Default::default()
    };
    assert!(
        standalone_activity_options(&activity, 1000)
            .unwrap_err()
            .to_string()
            .contains("ActivityId must not")
    );
    activity.activity_id = "id".into();
    activity.activity_type.as_mut().unwrap().name.push('\0');
    assert!(
        standalone_activity_options(&activity, 1000)
            .unwrap_err()
            .to_string()
            .contains("ActivityType must not")
    );
    for (name, build, field) in [("v\0", "b", "DeploymentName"), ("v", "b\0", "BuildId")] {
        let request = workflowservice::CreateWorkerDeploymentVersionRequest {
            deployment_version: Some(deployment_proto::WorkerDeploymentVersion {
                deployment_name: name.into(),
                build_id: build.into(),
            }),
            ..Default::default()
        };
        let error =
            create_worker_deployment_version_to_edge(request, NamespaceId::new()).unwrap_err();
        assert!(error.to_string().starts_with(field));
    }
    // A sticky queue is stored text, refused once the task matches.
    let request = workflowservice::RespondWorkflowTaskCompletedRequest {
        sticky_attributes: Some(taskqueue_proto::StickyExecutionAttributes {
            worker_task_queue: Some(normal_queue("sticky\0")),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(
        receipt_refusal(&request).starts_with("TaskQueue"),
        "{}",
        receipt_refusal(&request)
    );
}

/// The refusal a completion carries to the kernel, which answers it once the
/// task matches.
fn receipt_refusal(request: &workflowservice::RespondWorkflowTaskCompletedRequest) -> String {
    let translated = respond_completed_request_to_edge(request.clone())
        .expect("a refusal on receipt is carried, not returned");
    match translated.commands.as_slice() {
        [WorkflowCommand::RefusedOnReceipt { message, .. }] => message.clone(),
        other => panic!("expected only a refusal on receipt, got {other:?}"),
    }
}

#[test]
#[allow(deprecated)]
fn nul_in_one_time_target_is_refused_and_unread_fields_beside_it_are_not() {
    let one_time = |name: &str, build: &str| workflow::VersioningOverride {
        r#override: Some(workflow::versioning_override::Override::OneTime(
            workflow::versioning_override::OneTimeOverride {
                target_deployment_version: Some(deployment_proto::WorkerDeploymentVersion {
                    deployment_name: name.into(),
                    build_id: build.into(),
                }),
            },
        )),
        ..Default::default()
    };
    for (value, field) in [
        (one_time("d\0", "b"), "DeploymentName"),
        (one_time("d", "b\0"), "BuildId"),
    ] {
        let mut request = start();
        request.versioning_override = Some(value);
        let status = proto_conversion_status(start_request_to_edge(request).unwrap_err());
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            status.message(),
            format!("{field} must not contain the NUL character (U+0000).")
        );
    }
    // A missing target is refused by structure before any text is read.
    let mut missing = one_time("d", "b");
    missing.r#override = Some(workflow::versioning_override::Override::OneTime(
        workflow::versioning_override::OneTimeOverride {
            target_deployment_version: None,
        },
    ));
    missing.deployment = Some(deployment_proto::Deployment {
        series_name: "legacy\0".into(),
        build_id: "b".into(),
    });
    assert_eq!(
        refusal(versioning_override_to_edge(Some(missing))),
        "must provide target deployment version if override is one-time."
    );
    // A one-time override never reads the deprecated fields beside it, so
    // they are never stored and need no check.
    let mut beside = one_time("d", "b");
    beside.deployment = Some(deployment_proto::Deployment {
        series_name: "legacy\0".into(),
        build_id: "b".into(),
    });
    beside.pinned_version = "legacy\0.b".into();
    let mut request = start();
    request.versioning_override = Some(beside);
    start_request_to_edge(request).unwrap();
    // An unrecognised pin behavior is stored with its version, so the
    // version is checked as for an ordinary pin.
    let unrecognised = workflow::VersioningOverride {
        r#override: Some(workflow::versioning_override::Override::Pinned(
            workflow::versioning_override::PinnedOverride {
                behavior: 42,
                version: Some(deployment_proto::WorkerDeploymentVersion {
                    deployment_name: "d".into(),
                    build_id: "b\0".into(),
                }),
            },
        )),
        ..Default::default()
    };
    assert_eq!(
        refusal(versioning_override_to_edge(Some(unrecognised))),
        "BuildId must not contain the NUL character (U+0000)."
    );
}

#[test]
fn nul_in_a_pin_follows_structure_and_worker_identity_needs_sticky_dispatch() {
    let pinned = workflow::VersioningOverride {
        r#override: Some(workflow::versioning_override::Override::Pinned(
            workflow::versioning_override::PinnedOverride {
                behavior: 0,
                version: Some(deployment_proto::WorkerDeploymentVersion {
                    deployment_name: "deployment".into(),
                    build_id: "b\0".into(),
                }),
            },
        )),
        ..Default::default()
    };
    assert_eq!(
        refusal(versioning_override_to_edge(Some(pinned))),
        "must specify pinned override behavior if override is pinned."
    );
    let mut request = workflowservice::RespondWorkflowTaskCompletedRequest {
        identity: "worker\0".into(),
        ..Default::default()
    };
    assert!(
        respond_completed_request_to_edge(request.clone())
            .unwrap()
            .commands
            .is_empty()
    );
    request.sticky_attributes = Some(taskqueue_proto::StickyExecutionAttributes {
        worker_task_queue: Some(normal_queue("sticky")),
        ..Default::default()
    });
    assert_eq!(
        receipt_refusal(&request),
        "Identity must not contain the NUL character (U+0000)."
    );
    assert_eq!(
        refusal(validate_user_task_queue(Some(&normal_queue(&format!(
            "{}\0",
            "q".repeat(MAX_ID_LENGTH_LIMIT)
        ))))),
        "taskQueue length exceeds limit"
    );
}
