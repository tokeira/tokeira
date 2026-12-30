//! What becomes of a completion with an invalid command, a command over a limit, or a wrong
//! message for an update.
//!
//! v1.32.0 discards such a completion and fails its workflow task: at the first attempt history
//! gets the cause and a server failure, and the worker's call always gets an error
//! (`service/history/api/respondworkflowtaskcompleted/api.go:487-539,776-779 @ v1.32.0`). Every
//! engine that completes workflow tasks asks here what that failure is.
//!
//! **A [`CompletionFailure`] is a proposal.** What becomes of it depends on the attempt, and the
//! kernel decides that when it applies [`CompletionFailure::command`]:
//!
//! - At the first attempt the task fails, and history gets a `WorkflowTaskFailed`.
//! - At a repeated one the task stays started until its timeout and history gets nothing. The run
//!   stays open, also if a command was over a limit (`api.go:510-513 @ v1.32.0`).
//! - `UnhandledCommand` is the exception. It ends a repeated attempt as well. But that attempt is
//!   transient, so there is no `WorkflowTaskFailed` for it either (`api.go:515,1131-1153`,
//!   `service/history/workflow/workflow_task_state_machine.go:930-943 @ v1.32.0`).
//!
//! So whether the task has failed is read from the committed state: the command was applied, and
//! no started task is left. Whoever looks for the event misses the last case. The same state says
//! whether the run has ended. Nobody hears of either before that is known, and until then the
//! worker's answers to queries aren't given to those who asked.

use time::OffsetDateTime;
use tokeira_kernel::{Command, Reject, WorkflowTaskFailedCause, WorkflowTaskFailedRequest};
use tokeira_types::{Payload, RequestContext, WorkerIdentity, WorkflowTaskToken};

use crate::{
    KernelRejected, continue_as_new_advice_policy,
    errors::{InvalidWorkflowCommand, UpdateMessageNotFound},
    runtime::workflow_task::server_failure_payload,
};

/// A completion for which its workflow task is to fail. A repeated attempt fails only for
/// `UnhandledCommand`, and without an event in history. See the module's documentation.
#[derive(Debug)]
pub struct CompletionFailure {
    cause: WorkflowTaskFailedCause,
    /// `workflowTaskFailedCause.Message()`: the cause and what it says of itself, or the bare
    /// cause (`workflow_task_completed_handler.go:1614-1622 @ v1.32.0`).
    recorded: String,
    /// The server failure with that text. It is made together with this value, and so before a
    /// caller reads the clock for [`Self::command`]. To make it takes the longer the more a worker
    /// has sent, and the next attempt's time for heartbeats begins with the failure
    /// (`api.go:515,604-615`, `workflow_task_state_machine.go:407-412 @ v1.32.0`).
    details: Payload,
    /// A command over a size limit also terminates the workflow if the task fails for it
    /// (`workflow_task_completed_handler.go:1589-1603 @ v1.32.0`).
    terminates: bool,
    /// The error of a wrong message, and whether it is NotFound.
    of_message: Option<(String, bool)>,
}

impl CompletionFailure {
    /// The failure that `error` means, which has come from the completion. `None` if the task
    /// doesn't fail for it, whichever attempt it is.
    pub fn of(error: &anyhow::Error) -> Option<Self> {
        Self::of_with(error, server_failure_payload)
    }

    /// [`Self::of`], with something else in the place of what makes the payload. A test can let
    /// time pass there.
    pub(crate) fn of_with(
        error: &anyhow::Error,
        payload_of: impl FnOnce(&str) -> Payload,
    ) -> Option<Self> {
        let KernelRejected(reject) = error.downcast_ref()?;
        let (cause, reason, terminates, of_message) = match reject {
            Reject::InvalidCommandAttributes { cause, message } => {
                (cause.clone(), message.as_ref(), false, None)
            }
            Reject::CommandExceedsLimit { cause, message } => {
                (cause.clone(), Some(message), true, None)
            }
            Reject::BadUpdateMessage { message, not_found } => (
                WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage,
                Some(message),
                false,
                Some((message.clone(), *not_found)),
            ),
            _ => return None,
        };
        let recorded = match reason {
            Some(reason) => format!("{}: {reason}", cause.as_str()),
            None => cause.as_str().into_owned(),
        };
        Some(Self {
            cause,
            details: payload_of(&recorded),
            recorded,
            terminates,
            of_message,
        })
    }

    /// The command that fails the task `token` for it, at `now`. The failure is the server's, but
    /// it has the worker and the request of the completion, and not the worker's version
    /// (`failWorkflowTask`, `respondworkflowtaskcompleted/api.go:1131-1141 @ v1.32.0`).
    ///
    /// That it is applied doesn't mean that the task has failed. It hasn't if the state after it
    /// still has the task started.
    pub fn command(
        &self,
        token: &WorkflowTaskToken,
        worker_identity: WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
    ) -> Command {
        Command::WorkflowTaskCompletionFailed(WorkflowTaskFailedRequest {
            worker_version: None,
            logical_seq: token.logical_seq,
            started_event_id: token.started_event_id,
            failure_cause: self.cause.clone(),
            failure_details: Some(self.details.clone()),
            worker_identity,
            request,
            now,
            reset_reapply: Vec::new(),
            // Only a reset that makes a started event of its own reads this.
            history_size_bytes: 0,
            advice_policy: continue_as_new_advice_policy(),
            terminate_reason: self.terminates.then(|| self.recorded.clone()),
        })
    }

    /// The error for the worker. Of a wrong message it hears only what that says, and otherwise
    /// what history does.
    ///
    /// `task_failed` says what the committed state does: false if the task is still started there,
    /// and so goes on until its timeout. The worker's answers to queries aren't given to anybody
    /// then.
    pub fn answer(self, task_failed: bool) -> anyhow::Error {
        match self.of_message {
            Some((message, true)) => UpdateMessageNotFound {
                message,
                task_failed,
            }
            .into(),
            Some((message, false)) => InvalidWorkflowCommand {
                message,
                task_failed,
            }
            .into(),
            None => InvalidWorkflowCommand {
                message: self.recorded,
                task_failed,
            }
            .into(),
        }
    }

    /// What was wrong, for a log.
    pub(crate) fn refused(&self) -> &'static str {
        match self.of_message {
            Some(_) => "bad update message",
            None => "invalid command",
        }
    }
}
