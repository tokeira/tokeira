//! Resolve the run for calls that pass a possibly empty ID to the history
//! lease. A closed observation can be retried only before any effect commits.

use std::time::Duration;

use tokeira_kernel::Reject;
use tokeira_runtime::{CurrentRunChanged, ResetPublicationConflict, lane::KernelRejected};
use tokeira_types::RunKey;

use super::{EdgeError, EdgeResult, WorkflowService, parse_request_run_id};

/// Keep a closed refusal distinct until the pointer check. Other refusals
/// can share its public status and text without permitting another attempt.
pub(super) enum AttemptError {
    Failed(EdgeError),
    Closed(EdgeError),
    Moved,
}

impl From<EdgeError> for AttemptError {
    fn from(error: EdgeError) -> Self {
        Self::Failed(error)
    }
}

impl From<anyhow::Error> for AttemptError {
    fn from(error: anyhow::Error) -> Self {
        Self::runtime(error, EdgeError::from)
    }
}

impl AttemptError {
    /// Classify the typed refusal before applying the operation's wire mapping.
    pub(super) fn runtime(
        error: anyhow::Error,
        map: impl FnOnce(anyhow::Error) -> EdgeError,
    ) -> Self {
        if error.is::<CurrentRunChanged>() {
            Self::Moved
        } else if matches!(
            error.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(Reject::RunClosed(_)))
        ) {
            Self::Closed(map(error))
        } else {
            Self::Failed(map(error))
        }
    }
}

/// The selected run and whether the request permits following a replacement.
#[derive(Clone, Copy)]
pub(super) struct RunTarget<'a> {
    /// History notifications must use this attempt's key after success.
    pub(super) key: RunKey,
    /// An explicit ID bypasses every pointer check, even on a closed run.
    pub(super) current: bool,
    service: &'a WorkflowService,
    namespace: &'a str,
    workflow_id: &'a str,
}

impl RunTarget<'_> {
    /// Each attempted write has its own lane fence or publication CAS. Only
    /// a refusal or a closed no-op reaches this read, never a successful
    /// termination or admission. A committed close cannot reopen. Both stores
    /// publish a successor and its current pointer atomically (pair, reset,
    /// recovered reservation or new start), so a read after observing the
    /// close either confirms the closed answer or discards an effect-free
    /// attempt. A later reuse can linearize after the confirmed answer.
    pub(super) async fn confirm_closed(self) -> Result<(), AttemptError> {
        if self.current
            && self
                .service
                .resolve_parsed_execution_run_key(self.namespace, self.workflow_id, None)
                .await?
                != self.key
        {
            return Err(AttemptError::Moved);
        }
        Ok(())
    }

    /// Check the publication fence only on a confirmed, effect-free conflict.
    pub(super) async fn reset_error(self, error: anyhow::Error) -> AttemptError {
        // A failed publication wrote no participant. Distinguish a replacement
        // from an unrelated change to the same run before retrying the reset.
        if self.current
            && error.is::<ResetPublicationConflict>()
            && let Err(error) = self.confirm_closed().await
        {
            return error;
        }
        error.into()
    }
}

impl WorkflowService {
    /// Repeat all run-dependent validation on a replacement. The returned
    /// key belongs to the successful attempt, even if another start follows.
    pub(super) async fn with_run<
        'a,
        T: Send,
        F: Future<Output = Result<T, AttemptError>> + Send,
    >(
        &'a self,
        namespace: &'a str,
        workflow_id: &'a str,
        run_id: Option<&str>,
        apply: impl Fn(RunTarget<'a>) -> F + Sync,
    ) -> EdgeResult<(RunKey, T)> {
        let run_id = parse_request_run_id(run_id)?;
        self.retry_moved(|| async {
            // An explicit ID goes straight to the named lease, even if closed
            // (service/history/api/consistency_checker.go:187-198,236-272 @ v1.32.0).
            let key = self
                .resolve_parsed_execution_run_key(namespace, workflow_id, run_id)
                .await?;
            let target = RunTarget {
                key,
                current: run_id.is_none(),
                service: self,
                namespace,
                workflow_id,
            };
            match apply(target).await {
                Err(AttemptError::Closed(error)) => {
                    target.confirm_closed().await?;
                    Err(AttemptError::Failed(error))
                }
                result => result.map(|value| (key, value)),
            }
        })
        .await
    }

    /// Share the history service's retry budget with describe, whose resolver
    /// returns the selected key and the state together.
    pub(super) async fn retry_moved<T, F: Future<Output = Result<T, AttemptError>> + Send>(
        &self,
        attempt: impl Fn() -> F,
    ) -> EdgeResult<T> {
        // Only a moved pointer gets a second handler attempt. Resolve afresh
        // after the jittered 50 ms interval, since that successor may itself
        // have closed (service/history/api/retry_util.go:12-18 @ v1.32.0,
        // service/history/fx.go:264-268 @ v1.32.0, common/util.go:55-56,225-227 @ v1.32.0,
        // common/backoff/retrypolicy.go:143-145,173-184 @ v1.32.0).
        for attempt_number in 1..=2 {
            match attempt().await {
                Ok(value) => return Ok(value),
                Err(AttemptError::Failed(error) | AttemptError::Closed(error)) => {
                    return Err(error);
                }
                Err(AttemptError::Moved) if attempt_number == 1 => {
                    let base = Duration::from_millis(50);
                    let spread = base / 5;
                    let jitter = self.identities().next_uuid().as_u128() % spread.as_nanos();
                    tokio::time::sleep(base - spread + Duration::from_nanos(jitter as u64)).await;
                }
                Err(AttemptError::Moved) => break,
            }
        }
        // service/history/consts/const.go:29-30 @ v1.32.0
        Err(EdgeError::ServiceUnavailable(CurrentRunChanged.to_string()))
    }
}

/// Terminate and cancel discard the supplied run ID before taking the lease
/// when the caller restricts the chain. The kernel compares that restriction
/// against the same image it acts on, including on the second attempt
/// (service/history/api/terminateworkflow/api.go:31-57 @ v1.32.0,
/// service/history/api/requestcancelworkflow/api.go:29-61 @ v1.32.0).
pub(super) fn target_id<'a>(run_id: Option<&'a str>, first: Option<&str>) -> Option<&'a str> {
    run_id.filter(|_| first.is_none_or(str::is_empty))
}
