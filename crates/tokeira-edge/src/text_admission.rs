//! Admission of names and identifiers that reach DSQL text columns, including
//! through derived dispatch and visibility rows. Keep this at ingress so older
//! history and opaque payload bytes remain readable.

use tokeira_kernel::{WorkflowCommand, WorkflowTaskFailedCause as Cause};
use tokeira_proto::public::temporal::api::command::v1::command::Attributes;

use crate::search_attribute_admission;

/// DSQL rejects U+0000 even with UTF8 on both ends. Name the field as in
/// service/frontend/errors.go:26-32 @ v1.32.0 and never echo the offending
/// value into a failure that might itself be persisted.
pub(crate) fn check_text(field: &str, value: &str) -> Result<(), String> {
    if value.contains('\0') {
        return Err(format!(
            "{field} must not contain the NUL character (U+0000)."
        ));
    }
    Ok(())
}

pub(crate) fn check_version(deployment: &str, build: &str) -> Result<(), String> {
    check_text("DeploymentName", deployment)?;
    check_text("BuildId", build)
}

// A command error must travel through task completion so the failed task
// and its replacement commit together. Causes follow service/history/api/command_attr_validator.go:81,145,183,263,308,355-366,397,451-452,467,529-530
// and components/nexusoperations/workflow/commands.go:92-96 @ v1.32.0.
#[allow(deprecated)] // Cross-namespace commands still route by the legacy name.
pub(crate) fn command_refusal(attributes: &Attributes) -> Option<WorkflowCommand> {
    let (cause, result, search_attributes) = match attributes {
        Attributes::ScheduleActivityTaskCommandAttributes(a) => (
            Cause::BadScheduleActivityAttributes,
            check_text("ActivityId", &a.activity_id)
                .and_then(|()| {
                    check_text(
                        "ActivityType",
                        a.activity_type.as_ref().map_or("", |t| &t.name),
                    )
                })
                .and_then(|()| {
                    check_text("TaskQueue", a.task_queue.as_ref().map_or("", |q| &q.name))
                }),
            None,
        ),
        Attributes::StartTimerCommandAttributes(a) => (
            Cause::BadStartTimerAttributes,
            check_text("TimerId", &a.timer_id),
            None,
        ),
        Attributes::CancelTimerCommandAttributes(a) => (
            Cause::BadCancelTimerAttributes,
            check_text("TimerId", &a.timer_id),
            None,
        ),
        Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(a) => (
            Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
            check_text("Namespace", &a.namespace)
                .and_then(|()| check_text("WorkflowId", &a.workflow_id))
                .and_then(|()| check_text("RunId", &a.run_id)),
            None,
        ),
        Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) => (
            Cause::BadSignalWorkflowExecutionAttributes,
            check_text("Namespace", &a.namespace).and_then(|()| {
                if let Some(execution) = &a.execution {
                    check_text("WorkflowId", &execution.workflow_id)?;
                    check_text("RunId", &execution.run_id)?;
                }
                Ok(())
            }),
            None,
        ),
        Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a) => (
            Cause::BadContinueAsNewAttributes,
            check_text(
                "WorkflowType",
                a.workflow_type.as_ref().map_or("", |t| &t.name),
            )
            .and_then(|()| check_text("TaskQueue", a.task_queue.as_ref().map_or("", |q| &q.name))),
            a.search_attributes.as_ref(),
        ),
        Attributes::StartChildWorkflowExecutionCommandAttributes(a) => (
            Cause::BadStartChildExecutionAttributes,
            check_text("Namespace", &a.namespace)
                .and_then(|()| check_text("WorkflowId", &a.workflow_id))
                .and_then(|()| {
                    check_text(
                        "WorkflowType",
                        a.workflow_type.as_ref().map_or("", |t| &t.name),
                    )
                })
                .and_then(|()| {
                    check_text("TaskQueue", a.task_queue.as_ref().map_or("", |q| &q.name))
                }),
            a.search_attributes.as_ref(),
        ),
        Attributes::UpsertWorkflowSearchAttributesCommandAttributes(a) => (
            Cause::BadSearchAttributes,
            Ok(()),
            a.search_attributes.as_ref(),
        ),
        Attributes::ScheduleNexusOperationCommandAttributes(a) => (
            Cause::BadScheduleNexusOperationAttributes,
            check_text("NexusEndpoint", &a.endpoint),
            None,
        ),
        _ => return None,
    };
    if let Err(message) = result {
        // The existing wire-attribute error carries the cause and text to
        // the kernel. Omit invalid names from its diagnostic context.
        return Some(WorkflowCommand::InvalidDuration {
            cause,
            message,
            workflow_type: String::new(),
            task_queue: String::new(),
        });
    }
    search_attribute_admission::check_text_fields(search_attributes)
        .err()
        .map(|message| WorkflowCommand::InvalidSearchAttributes { message })
}
